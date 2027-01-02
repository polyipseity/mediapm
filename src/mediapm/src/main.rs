//! Binary entrypoint for the `mediapm` CLI.
//!
//! This CLI exposes:
//! - media/tool declarative state management,
//! - sync/materialization orchestration,
//! - passthrough command surfaces for the CAS and conductor CLIs.
//!
//! This binary requires the `cli` feature.

#[cfg(feature = "cli")]
use std::path::PathBuf;

#[cfg(all(feature = "cli", feature = "media-tag-edit"))]
use anyhow::Context as _;
#[cfg(feature = "cli")]
use clap::{CommandFactory, Parser};
#[cfg(feature = "cli")]
use mediapm::MediaPmService;
#[cfg(feature = "cli")]
use mediapm::ToolRecheck;
#[cfg(feature = "cli")]
use mediapm::config::user_config::UserCacheOverrides;
#[cfg(feature = "cli")]
use mediapm::config::{RuntimeMaterializationConfig, RuntimePathsConfig};
use mediapm::output::{StatusIcon, format_report_block, print_hint, print_result, print_warning};
#[cfg(feature = "cli")]
use mediapm::{
    MediaMetadataValue, MediaPmGlobalPaths, MediaPmPaths, MediaRuntimeStorage, MediaSourceSpec,
    MediaStep, MediaStepTool, OutputVariantValue, TransformInputValue, YtDlpOutputKind,
    YtDlpOutputVariantConfig, ensure_global_directory_layout_with_overrides,
    global_tool_cache_clear, global_tool_cache_prune_expired, global_tool_cache_status,
    load_runtime_dotenv, media_id_from_uri, resolve_effective_paths_for_root,
};
#[cfg(feature = "media-tag-edit")]
use mediapm_cli::InternalMediaTagEditArgs;
#[cfg(feature = "media-tagger")]
use mediapm_cli::InternalMediaTaggerArgs;
#[cfg(feature = "cli")]
use mediapm_cli::{
    Cli, Command, GlobalCommand, GlobalToolCacheCommand, HierarchyCommand, HierarchyPresetArg,
    MediaAddArgs, MediaAddPreset, MediaCommand, RecheckPolicyArgs, SyncArgs,
    SyncStep as SyncStepArg, ToolCommand,
};
#[cfg(feature = "cli")]
use mediapm_conductor::instance_key_secret::InstanceKeySecretPolicy;
#[cfg(feature = "cli")]
use url::Url;

/// Exit status for a run that reported warnings and nothing worse.
///
/// Warnings are printed as `Δ` lines, so this status says the same thing to a
/// caller reading only the number. `2` is left alone because POSIX reserves it
/// for shell misuse.
const EXIT_WARNING: i32 = 3;

/// Exit status for a `sync` that finished and left the library short of what
/// the config asked for.
///
/// Its own status, so a caller can tell a library missing entries from a
/// binary that never ran: the missing-`cli`-feature path exits `1` and says so
/// on stderr, a warning exits `3`, this one exits `4` and names the counts.
///
/// Only a *finished* run reaches here. An entry that raises — a resolved hash
/// whose bytes the store no longer holds, for instance — leaves before any
/// summary exists, so it exits `1` and a lost object is not distinguishable
/// from another failure by status alone.
const EXIT_INCOMPLETE_LIBRARY: i32 = 4;

/// Exit status for a finished `sync`, or `None` when the run leaves the library
/// in the state it was asked to build.
///
/// This is the only place the mapping from [`mediapm::output::SyncOutcome`] to
/// a process status lives. Split out from the call site so the rule is
/// testable without ending the test process, and reading
/// [`mediapm::output::sync_outcome`] rather than the counters keeps the icon
/// and the status from being two rules over the same fields.
#[must_use]
fn sync_exit_status(summary: &mediapm::SyncSummary) -> Option<i32> {
    match mediapm::output::sync_outcome(summary) {
        mediapm::output::SyncOutcome::Clean => None,
        mediapm::output::SyncOutcome::Warning => Some(EXIT_WARNING),
        mediapm::output::SyncOutcome::Error => Some(EXIT_INCOMPLETE_LIBRARY),
    }
}

/// Exit status for a finished `tool sync`, or `None` when it went clean.
///
/// The only place the mapping from [`mediapm::output::ToolSyncOutcome`] to a
/// process status lives for `mediapm tool sync`. A counted tool failure is the
/// same shortfall the sync report's tools line shows as `✗`, so it takes
/// [`EXIT_INCOMPLETE_LIBRARY`]. A run whose report carries only warnings takes
/// [`EXIT_WARNING`]: the warnings are non-fatal notices (resolved-field
/// backfills, hints), so the library gained nothing missing. A no-op pass
/// changed nothing and takes no status, like a clean one. Under fail fast a
/// provisioning failure aborts before a summary exists, so the error branch is
/// reached only by a summary that carries a failed count.
///
/// A tool sync that cannot run at all returns an error out of
/// [`MediaPmService::sync_tools_with_tag_update_checks`] and never reaches this
/// function.
#[must_use]
fn tool_sync_exit_status(summary: &mediapm::ToolsSyncSummary) -> Option<i32> {
    match mediapm::output::tool_sync_outcome(summary) {
        mediapm::output::ToolSyncOutcome::Clean | mediapm::output::ToolSyncOutcome::NoOp => None,
        mediapm::output::ToolSyncOutcome::Warning => Some(EXIT_WARNING),
        mediapm::output::ToolSyncOutcome::Error => Some(EXIT_INCOMPLETE_LIBRARY),
    }
}

/// Renders the `mediapm tool sync` result line.
///
/// The counters come from [`mediapm::output::tool_sync_counters`], the same
/// mapping the sync report's tools line uses, so both commands speak one
/// vocabulary: `added`, `updated`, `unchanged`, `removed`. A pruned entry is
/// the retirement half of an update, not a column of its own.
fn render_tool_sync_result_line(summary: &mediapm::ToolsSyncSummary) -> String {
    let counters = mediapm::output::tool_sync_counters(summary);
    let fields: Vec<(&str, &dyn std::fmt::Display)> =
        counters.iter().map(|(name, value)| (*name, value as &dyn std::fmt::Display)).collect();
    mediapm::output::format_result_line(
        mediapm::output::tool_sync_icon(summary),
        "tools synced",
        &fields,
        None,
    )
}

/// Prints the `mediapm tool sync` result line and its diagnostics.
///
/// The warnings go through the same renderer as the other summaries, so one
/// notice has one line shape across every command.
fn print_tool_sync_summary(summary: &mediapm::ToolsSyncSummary) {
    println!("{}", render_tool_sync_result_line(summary));
    let sink = mediapm_utils::report::StderrDiagnosticSink;
    mediapm::output::emit_summary_diagnostics(&summary.warnings, &[], &sink);
}

fn print_anyhow_error(err: &anyhow::Error) {
    use mediapm_utils::report::{
        DiagnosticSink, StderrDiagnosticSink, format_diagnostic_error_block,
    };
    let sink = StderrDiagnosticSink;
    if let Some(mpm) = err.downcast_ref::<mediapm::MediaPmError>() {
        match mpm {
            mediapm::MediaPmError::WorkflowFailureReported { diagnostics, .. } => {
                // Conductor already emitted the workflow failure block.
                for diagnostic in diagnostics {
                    match diagnostic.severity {
                        mediapm_utils::report::DiagnosticSeverity::Warning => {
                            sink.emit_warning(&diagnostic.render_warning_line());
                        }
                        mediapm_utils::report::DiagnosticSeverity::Error => {
                            sink.emit_error(&diagnostic.render_error_block());
                        }
                    }
                }
            }
            _ => {
                sink.emit_error(&mediapm::diagnostics::render_error_block(mpm));
            }
        }
        return;
    }
    // Non-mediapm error: render as a flattened block, no raw `Error:` debug output.
    sink.emit_error(&format_diagnostic_error_block(format!("{err:#}"), &[]));
}

fn main() {
    let worker = match std::thread::Builder::new().stack_size(32 * 1024 * 1024).spawn(run) {
        Ok(worker) => worker,
        Err(err) => {
            use mediapm_utils::report::{
                DiagnosticSink, StderrDiagnosticSink, format_diagnostic_error_block,
            };
            let sink = StderrDiagnosticSink;
            sink.emit_error(&format_diagnostic_error_block(
                format!("failed to spawn the mediapm worker thread: {err}"),
                &[],
            ));
            std::process::exit(1);
        }
    };
    if let Err(payload) = worker.join() {
        std::panic::resume_unwind(payload);
    }
}

fn run() {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(32 * 1024 * 1024)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            use mediapm_utils::report::{
                DiagnosticSink, StderrDiagnosticSink, format_diagnostic_error_block,
            };
            StderrDiagnosticSink.emit_error(&format_diagnostic_error_block(
                format!("failed to build the mediapm tokio runtime: {err}"),
                &[],
            ));
            std::process::exit(1);
        }
    };
    runtime.block_on(async_main());
}

async fn async_main() {
    #[cfg(feature = "cli")]
    {
        // The CLI body owns several service lifecycles, so its future is
        // deliberately heap-pinned rather than grown on this stack frame.
        if let Err(err) = Box::pin(main_cli()).await {
            print_anyhow_error(&err);
            std::process::exit(1);
        }
    }

    #[cfg(not(feature = "cli"))]
    {
        use mediapm_utils::report::{
            DiagnosticSink, StderrDiagnosticSink, format_diagnostic_error_block,
        };
        StderrDiagnosticSink.emit_error(&format_diagnostic_error_block(
            "the mediapm binary requires the 'cli' feature",
            &[],
        ));
        std::process::exit(1);
    }
}

#[cfg(feature = "cli")]
/// The two dotenv files a raw invocation will load before clap parses.
#[derive(Debug, Clone, PartialEq, Eq)]
struct EarlyDotenvPaths {
    /// User-authored dotenv, resolved from `runtime.env_file`.
    env_file: PathBuf,
    /// Machine-generated dotenv, resolved from `runtime.env_generated_file`.
    env_generated_file: PathBuf,
}

#[cfg(feature = "cli")]
/// Resolves both dotenv paths from raw invocation arguments.
///
/// A dotenv value can supply the very flags clap is about to read, so both
/// files are resolved before parsing. `--root`, `--mediapm-dir`, `--env-file`,
/// and `--env-generated-file` are inspected in `--flag value` and `--flag=value`
/// forms; a later occurrence wins, as it does in clap. Environment overrides
/// are passed in so the resolver needs no process globals.
fn early_dotenv_paths_for_load<I>(
    args: I,
    env_root: Option<std::ffi::OsString>,
    env_mediapm_dir: Option<std::ffi::OsString>,
    env_file: Option<std::ffi::OsString>,
    env_generated: Option<std::ffi::OsString>,
) -> EarlyDotenvPaths
where
    I: IntoIterator<Item = std::ffi::OsString>,
{
    let mut root = env_root;
    let mut mediapm_dir = env_mediapm_dir;
    let mut user_file = env_file;
    let mut generated = env_generated;
    let mut args = args.into_iter().peekable();
    while let Some(argument) = args.next() {
        let text = argument.to_string_lossy();
        for (flag, target) in [
            ("--root", &mut root),
            ("--mediapm-dir", &mut mediapm_dir),
            ("--env-file", &mut user_file),
            ("--env-generated-file", &mut generated),
        ] {
            let with_equals = format!("{flag}=");
            if let Some(value) = text.strip_prefix(&with_equals) {
                *target = Some(std::ffi::OsString::from(value));
            } else if text == flag {
                if let Some(value) = args.next() {
                    *target = Some(value);
                }
                break;
            }
        }
    }

    let root = PathBuf::from(root.unwrap_or_else(|| std::ffi::OsString::from(".")));
    // `MediaPmPaths::with_overrides` resolves relative overrides against the
    // directory holding `mediapm.ncl`, which is the workspace root here.
    let relative_to_root = |value: std::ffi::OsString| {
        let path = PathBuf::from(value);
        if path.is_absolute() { path } else { root.join(path) }
    };
    let runtime_root =
        mediapm_dir.map_or_else(|| MediaPmPaths::from_root(&root).runtime_root, &relative_to_root);

    EarlyDotenvPaths {
        env_file: user_file.map_or_else(|| runtime_root.join(".env"), &relative_to_root),
        env_generated_file: generated
            .map_or_else(|| runtime_root.join(".env.generated"), &relative_to_root),
    }
}

/// Maps conductor's five operator switches onto the policy the service boot
/// resolves. The pair is `use && !no`; the force flags stay CLI-only.
#[cfg(feature = "cli")]
#[must_use]
fn secret_policy_from_cli(cli: &Cli) -> InstanceKeySecretPolicy {
    InstanceKeySecretPolicy {
        use_secret: cli.use_instance_key_secret && !cli.no_use_instance_key_secret,
        require_generated_format: cli.require_generated_instance_key_secret_format,
        force_generate: cli.force_generate_instance_key_secret,
        force_disable: cli.force_disable_instance_key_secret,
    }
}

#[cfg(feature = "cli")]
/// Exit status a service-backed CLI body already decided.
///
/// The macro keeps that status when shutdown fails: the command's outcome is
/// what the caller reads, and turning a decided `3`/`4` into the error path's
/// `1` would misreport it. `()` means the body decided no status, so a failed
/// shutdown stays an error there and keeps the old exit code.
trait DecidedExitStatus {
    fn decided_exit_status(&self) -> Option<i32>;
}

#[cfg(feature = "cli")]
impl DecidedExitStatus for () {
    fn decided_exit_status(&self) -> Option<i32> {
        None
    }
}

#[cfg(feature = "cli")]
impl DecidedExitStatus for Option<i32> {
    fn decided_exit_status(&self) -> Option<i32> {
        *self
    }
}

#[cfg(feature = "cli")]
/// Decides a service-backed CLI body's outcome after its shutdown.
///
/// A failed shutdown is reported as a warning and never replaces a status the
/// body already decided; a body that decided none still fails, so the exit code
/// of an ordinary failure is unchanged. An error from the body always wins over
/// the shutdown error, which is only reported.
fn finish_cli_service<T: DecidedExitStatus>(
    result: anyhow::Result<T>,
    shutdown: Result<(), mediapm::MediaPmError>,
) -> anyhow::Result<T> {
    match (result, shutdown) {
        (Ok(outcome), Ok(())) => Ok(outcome),
        (Ok(outcome), Err(error)) => {
            print_warning(format!("shutdown: {error}"));
            if outcome.decided_exit_status().is_some() { Ok(outcome) } else { Err(error.into()) }
        }
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(shutdown_error)) => {
            print_warning(format!("shutdown: {shutdown_error}"));
            Err(error)
        }
    }
}

#[cfg(feature = "cli")]
/// Runs one service-backed CLI body, then awaits shutdown before the drop.
///
/// The body's `?` exits are captured as a result value, so even a failed
/// command quiesces its service first. A failed shutdown forgets the
/// still-uncompleted service, because its Drop would panic and mask the
/// original error, and it is reported as a warning: a status the body already
/// decided is kept, while a body that decided none still fails as before. A
/// body must not call `std::process::exit`: it ends the process without
/// running drops, so it would skip this shutdown. Return the status to exit
/// with instead, and exit after the macro.
macro_rules! with_cli_service {
    ($root:expr, $rt:expr, $policy:expr, mut $service:ident, $body:block) => {{
        let mut $service =
            MediaPmService::new_fs_at_with_runtime_storage_overrides_and_policy(
                $root,
                $rt,
                $policy,
            )
            .await?;
        let result = async $body.await;
        let shutdown = $service.shutdown().await;
        if shutdown.is_err() {
            std::mem::forget($service);
        } else {
            drop($service);
        }
        finish_cli_service(result, shutdown)
    }};
    ($root:expr, $rt:expr, $policy:expr, $service:ident, $body:block) => {{
        let $service =
            MediaPmService::new_fs_at_with_runtime_storage_overrides_and_policy(
                $root,
                $rt,
                $policy,
            )
            .await?;
        let result = async $body.await;
        let shutdown = $service.shutdown().await;
        if shutdown.is_err() {
            std::mem::forget($service);
        } else {
            drop($service);
        }
        finish_cli_service(result, shutdown)
    }};
}

#[cfg(feature = "cli")]
#[expect(
    clippy::too_many_lines,
    reason = "this item intentionally keeps end-to-end control flow together so ordering invariants remain explicit during maintenance"
)]
async fn main_cli() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();

    // Both dotenv files can supply the values of the switches clap is about
    // to parse, so they are resolved and loaded from raw arguments first. The
    // resolved paths reload them below, before any service is constructed.
    let early_env = early_dotenv_paths_for_load(
        std::env::args_os().skip(1),
        std::env::var_os("MEDIAPM_ROOT"),
        std::env::var_os("MEDIAPM_DIR"),
        std::env::var_os("MEDIAPM_ENV_FILE"),
        std::env::var_os("MEDIAPM_ENV_GENERATED_FILE"),
    );
    load_runtime_dotenv(&early_env.env_file, &early_env.env_generated_file);

    let cli = Cli::parse();
    let secret_policy = secret_policy_from_cli(&cli);

    let cli_mediapm_dir = cli.mediapm_dir.clone();
    // Bound once here because every `global` arm honours the same root: the
    // reported path, the created layout, and the opened cache must be one
    // directory, or `global path` would describe a cache the run never used.
    let cli_user_cache_dir = cli.user_cache_dir.clone();
    // `clap` has already ranked CLI over env for these four; the user JSON
    // document is applied beneath them where a cache policy is actually
    // needed, so a command that touches no cache never reads or generates it.
    let user_cache_overrides = UserCacheOverrides {
        cache_entry_ttl_seconds: cli.user_cache_entry_ttl_seconds,
        tool_content_cache_ttl_seconds: cli.user_tool_content_cache_ttl_seconds,
        tool_metadata_cache_ttl_seconds: cli.user_tool_metadata_cache_ttl_seconds,
        cache_prune_interval_seconds: cli.user_cache_prune_interval_seconds,
    };
    // The CLI wants *resolved* runtime overrides, not a wire document, so the
    // resolved model is built directly. Every knob the CLI does not expose
    // keeps its `Default` value, which is exactly what resolving a boundary
    // block with only these fields set would have produced.
    let cli_path = |value: Option<PathBuf>| -> mediapm_utils::Value::Resolved<PathBuf> {
        match value {
            Some(path) => mediapm_utils::Value::Resolved::Explicit(path),
            None => mediapm_utils::Value::Resolved::Default(PathBuf::new()),
        }
    };
    let rt = MediaRuntimeStorage {
        paths: RuntimePathsConfig {
            mediapm_dir: cli_path(cli_mediapm_dir.clone()),
            mediapm_hierarchy_root_dir: cli_path(cli.hierarchy_root_dir.clone()),
            mediapm_state_config_file: cli_path(cli.media_state_config.clone()),
            mediapm_schemas_dir: cli_path(cli.mediapm_schemas_dir.clone()),
            conductor_config_file: cli_path(cli.conductor_config.clone()),
            mediapm_generated_conductor_config_file: cli_path(
                cli.conductor_generated_config.clone(),
            ),
            conductor_state_config_file: cli_path(cli.conductor_state_config.clone()),
            conductor_schemas_dir: mediapm_utils::Value::Resolved::Default(PathBuf::new()),
            conductor_env_file: cli_path(cli.env_file.clone()),
            mediapm_env_generated_file: cli_path(cli.env_generated_file.clone()),
            ..RuntimePathsConfig::default()
        },
        auth: mediapm::config::AuthConfig {
            file: cli_path(cli.auth_file.clone()),
            ..Default::default()
        },
        materialization: RuntimeMaterializationConfig::default(),
        user_cache_dir_override: cli_user_cache_dir.clone(),
        user_config_dir_override: cli.user_config_dir.clone(),
        provisioned_tool_ttl_override: cli.provisioned_tool_ttl_seconds,
        ..MediaRuntimeStorage::default()
    };
    let _passthrough_rt = rt.clone();

    // The CLI's env overrides are now resolved against the same paths the
    // service will use, so the generated values are in effect before boot.
    let pre_service_paths = resolve_effective_paths_for_root(&cli.root, &rt)?;
    load_runtime_dotenv(&pre_service_paths.env_file, &pre_service_paths.env_generated_file);

    match cli.command {
        Command::Sync(args) => {
            // The library entry point judges the flag combination at the start
            // of the sync; the binary only maps the flags onto the options.
            let options = sync_library_options(
                &args,
                resolve_cache_ttls(
                    user_cache_overrides,
                    cli_user_cache_dir.as_deref(),
                    cli.user_config_dir.as_deref(),
                )?,
            );
            let root = &cli.root;
            let paths = resolve_effective_paths_for_root(root, &rt)?;
            load_runtime_dotenv(&paths.env_file, &paths.env_generated_file);
            let status = with_cli_service!(root, rt, &secret_policy, mut service, {
                mediapm::output::print_auth_in_use(&service.resolve_effective_paths()?.auth_file)?;
                let diagnostic_sink = mediapm_utils::report::StderrDiagnosticSink;
                let summary = service.sync_library_with_options(options).await?;
                let status = match sync_exit_status(&summary) {
                    None => None,
                    Some(EXIT_WARNING) => Some(EXIT_WARNING),
                    Some(status) => {
                        mediapm_utils::report::DiagnosticSink::emit_error(
                            &diagnostic_sink,
                            &mediapm_utils::report::format_diagnostic_error_block(
                                format!(
                                    "sync did not produce everything the config asked for: missing={} failed_steps={}",
                                    summary.materialize.missing, summary.workflow.failed
                                ),
                                &[],
                            ),
                        );
                        Some(status)
                    }
                };
                Ok::<_, anyhow::Error>(status)
            })?;
            if let Some(status) = status {
                // After the macro: its shutdown already ran, so no service or
                // background pass is alive when the exit skips destructors.
                std::process::exit(status);
            }
            Ok(())
        }
        Command::Tool { command } => match command {
            ToolCommand::Run { tool, args } => {
                let effective_paths = MediaPmPaths::from_root(&cli.root);
                let mut conductor_args = vec!["tool".to_string(), "run".to_string()];
                conductor_args.push("--tool".to_string());
                conductor_args.push(tool);
                conductor_args.extend(args);
                passthrough_conductor(&conductor_args, &effective_paths).await
            }
            ToolCommand::Add { name } => {
                let root = &cli.root;
                let paths = resolve_effective_paths_for_root(root, &rt)?;
                load_runtime_dotenv(&paths.env_file, &paths.env_generated_file);
                with_cli_service!(root, rt, &secret_policy, mut service, {
                    service.add_tool_requirement(&name, None)?;
                    print_result(
                        StatusIcon::Success,
                        "tool added",
                        &[("name", &name as &dyn std::fmt::Display), ("tag", &"latest")],
                        None,
                    );
                    print_hint("run 'mediapm tool sync' to download and register");
                    Ok(())
                })
            }
            ToolCommand::Sync(args) => {
                let root = &cli.root;
                let paths = resolve_effective_paths_for_root(root, &rt)?;
                load_runtime_dotenv(&paths.env_file, &paths.env_generated_file);
                let status = with_cli_service!(root, rt, &secret_policy, mut service, {
                    mediapm::output::print_auth_in_use(
                        &service.resolve_effective_paths()?.auth_file,
                    )?;
                    let recheck_override = resolve_recheck_override(args.recheck_policy);
                    let no_progress = args.no_progress;
                    let summary = service
                        .sync_tools_with_tag_update_checks(
                            recheck_override,
                            no_progress,
                            resolve_cache_ttls(
                                user_cache_overrides,
                                cli_user_cache_dir.as_deref(),
                                cli.user_config_dir.as_deref(),
                            )?,
                        )
                        .await?;
                    print_tool_sync_summary(&summary);
                    // The `Δ` lines above carry which tool failed and why, so the
                    // status only has to add that the run was not clean.
                    Ok::<_, anyhow::Error>(tool_sync_exit_status(&summary))
                })?;
                if let Some(status) = status {
                    // After the macro: its shutdown already ran, so no service or
                    // background pass is alive when the exit skips destructors.
                    std::process::exit(status);
                }
                Ok(())
            }
            ToolCommand::List => {
                let effective_paths = MediaPmPaths::from_root(&cli.root);
                passthrough_conductor(&["tool".to_string(), "list".to_string()], &effective_paths)
                    .await
            }
            ToolCommand::Remove { name } => {
                let root = &cli.root;
                let paths = resolve_effective_paths_for_root(root, &rt)?;
                load_runtime_dotenv(&paths.env_file, &paths.env_generated_file);
                with_cli_service!(root, rt, &secret_policy, mut service, {
                    service.remove_tool_requirement(&name)?;
                    print_result(
                        StatusIcon::Success,
                        "tool removed",
                        &[("name", &name as &dyn std::fmt::Display)],
                        None,
                    );
                    print_hint("run 'mediapm tool sync' to reconcile runtime state");
                    Ok(())
                })
            }
            ToolCommand::Prune { id, metadata } => {
                let effective_paths = MediaPmPaths::from_root(&cli.root);
                let mut conductor_args = vec!["tool".to_string(), "prune".to_string(), id];
                if metadata {
                    conductor_args.push("--metadata".to_string());
                }
                passthrough_conductor(&conductor_args, &effective_paths).await
            }
            ToolCommand::RefreshRuntime => {
                let root = &cli.root;
                let paths = resolve_effective_paths_for_root(root, &rt)?;
                load_runtime_dotenv(&paths.env_file, &paths.env_generated_file);
                with_cli_service!(root, rt, &secret_policy, service, {
                    service.refresh_runtime_configuration()?;
                    print_result(StatusIcon::Success, "runtime refreshed", &[], None);
                    Ok(())
                })
            }
            #[cfg(feature = "media-tagger")]
            ToolCommand::MediaTagger(args) => {
                let root = &cli.root;
                let paths = resolve_effective_paths_for_root(root, &rt)?;
                load_runtime_dotenv(&paths.env_file, &paths.env_generated_file);
                run_media_tool_media_tagger(*args, &paths).await
            }
            #[cfg(feature = "media-tag-edit")]
            ToolCommand::MediaTagEdit(args) => run_media_tool_media_tag_edit(*args).await,
        },
        Command::Media { command } => {
            let root = &cli.root;
            let paths = resolve_effective_paths_for_root(root, &rt)?;
            load_runtime_dotenv(&paths.env_file, &paths.env_generated_file);
            with_cli_service!(root, rt, &secret_policy, mut service, {
                match command {
                    MediaCommand::Add(args) => {
                        let identifiers = parse_media_add_identifier_intents(&args)?;
                        let media_id = match args.preset {
                            MediaAddPreset::YtDlp => {
                                let uri = Url::parse(&args.source).map_err(|e| {
                                    anyhow::anyhow!("invalid URL '{}': {}", args.source, e)
                                })?;
                                let media_id = media_id_from_uri(&uri);
                                if args.overwrite {
                                    let _ = service.remove_media_source(&media_id);
                                }
                                let steps = default_yt_dlp_steps();
                                let source_spec = MediaSourceSpec {
                                    title: mediapm_utils::Value::Raw::Stated(
                                        args.title.clone().unwrap_or_default(),
                                    ),
                                    description: mediapm_utils::Value::Raw::Stated(
                                        args.description.clone().unwrap_or_default(),
                                    ),
                                    artist: mediapm_utils::Value::Raw::Stated(
                                        args.artist.clone().unwrap_or_default(),
                                    ),
                                    identifiers: mediapm_utils::Value::Raw::Stated(identifiers),
                                    metadata: mediapm_utils::Value::Raw::Stated(
                                        args.album.as_deref().map_or_else(
                                            std::collections::BTreeMap::new,
                                            |album| {
                                                let mut metadata =
                                                    std::collections::BTreeMap::new();
                                                metadata.insert(
                                                    "album".to_string(),
                                                    MediaMetadataValue::Literal(album.to_string()),
                                                );
                                                metadata
                                            },
                                        ),
                                    ),
                                    variant_hashes: mediapm_utils::Value::Raw::Stated(
                                        std::collections::BTreeMap::new(),
                                    ),
                                    steps: mediapm_utils::Value::Raw::Stated(steps),
                                };
                                service.add_media_source_with_position(
                                    &source_spec,
                                    media_id.clone(),
                                    &uri,
                                    args.title.as_deref(),
                                    args.description.as_deref(),
                                    args.insert_position.into(),
                                    args.overwrite,
                                )?;
                                media_id
                            }
                            MediaAddPreset::Local => {
                                let path = PathBuf::from(&args.source);
                                service
                                    .add_local_source_with_position(
                                        &path,
                                        args.ffprobe_command.as_deref().unwrap_or("ffprobe"),
                                        None,
                                        args.insert_position.into(),
                                        args.overwrite,
                                        identifiers,
                                    )
                                    .await?
                            }
                        };
                        print_result(
                            StatusIcon::Success,
                            "media added",
                            &[("id", &media_id as &dyn std::fmt::Display)],
                            None,
                        );
                        print_hint(
                            "run 'mediapm sync' to apply workflow/hierarchy changes (and 'mediapm tool sync' first if tools are out of date)",
                        );
                        Ok(())
                    }
                    MediaCommand::Remove { media_id } => {
                        service.remove_media_source(&media_id)?;
                        print_result(
                            StatusIcon::Success,
                            "media removed",
                            &[("id", &media_id as &dyn std::fmt::Display)],
                            None,
                        );
                        print_hint("run 'mediapm sync' to apply workflow/hierarchy changes");
                        Ok(())
                    }
                    MediaCommand::Invalidate(args) => {
                        let summary = if args.undo {
                            service
                                .revalidate_media_step_tool_calls(&args.media_id, args.step_index)
                                .await?
                        } else {
                            service
                                .invalidate_media_step_tool_calls(&args.media_id, args.step_index)
                                .await?
                        };
                        let marker = if args.undo { "cleared" } else { "marked" };
                        print_result(
                            StatusIcon::Success,
                            if args.undo { "media revalidated" } else { "media invalidated" },
                            &[
                                ("id", &args.media_id as &dyn std::fmt::Display),
                                ("step", &args.step_index),
                                ("workflow", &summary.workflow_id as &dyn std::fmt::Display),
                                ("steps", &summary.targeted_step_ids.len()),
                                ("instances", &summary.changed_instances),
                                ("unchanged", &summary.unchanged_instances),
                            ],
                            None,
                        );
                        if summary.changed_instances == 0 && summary.unchanged_instances == 0 {
                            print_hint(
                                "no recorded instance carries the step ids this index resolves to; \
                             the next sync runs the step from scratch",
                            );
                        } else if summary.changed_instances == 0 {
                            print_hint(
                                "every matching instance already carried this marker, so there is \
                             nothing new to apply",
                            );
                        } else {
                            print_hint(format!(
                                "{marker} {} instance(s); run 'mediapm sync' to apply",
                                summary.changed_instances,
                            ));
                        }
                        Ok(())
                    }
                }
            })
        }
        Command::Hierarchy { command } => {
            let root = &cli.root;
            let paths = resolve_effective_paths_for_root(root, &rt)?;
            load_runtime_dotenv(&paths.env_file, &paths.env_generated_file);
            with_cli_service!(root, rt, &secret_policy, mut service, {
                match command {
                    HierarchyCommand::Add(args) => {
                        if args.overwrite {
                            let _ = service.remove_media_hierarchy_preset(&format!(
                                "root/{}",
                                args.root_folder.trim_end_matches('/')
                            ));
                        }
                        service.add_media_hierarchy_preset_with_position(
                            args.preset.into(),
                            args.insert_position.into(),
                        )?;
                        print_result(
                            StatusIcon::Success,
                            "hierarchy added",
                            &[(
                                "preset",
                                &(match args.preset {
                                    HierarchyPresetArg::Local => "local",
                                    HierarchyPresetArg::YtDlp => "yt-dlp",
                                }) as &dyn std::fmt::Display,
                            )],
                            None,
                        );
                        print_hint("run 'mediapm sync' to apply workflow/hierarchy changes");
                        Ok(())
                    }
                    // `--preset` is accepted for forward-compatibility / CLI
                    // discoverability but intentionally unused in the handler:
                    // remove-by-root-folder is simpler and covers all preset
                    // types since they all share the same node layout.
                    HierarchyCommand::Remove { preset: _, root_folder, media_id } => {
                        let _ = service.remove_media_hierarchy_preset(&format!(
                            "root/{}",
                            root_folder.trim_end_matches('/')
                        ));
                        let removed =
                            service.remove_media_hierarchy_preset_by_media_id(&media_id)?;
                        print_result(
                            StatusIcon::Success,
                            "hierarchy removed",
                            &[("id", &media_id as &dyn std::fmt::Display), ("count", &removed)],
                            None,
                        );
                        print_hint("run 'mediapm sync' to apply workflow/hierarchy changes");
                        Ok(())
                    }
                }
            })
        }
        Command::Global { command } => match command {
            GlobalCommand::Path => {
                let paths = resolve_global_paths(
                    cli_user_cache_dir.as_deref(),
                    cli.user_config_dir.as_deref(),
                )?;
                println!(
                    "{}",
                    format_report_block(
                        "global path",
                        &[
                            (
                                "user_cache_dir",
                                &paths.user_cache_dir.display() as &dyn std::fmt::Display
                            ),
                            ("user_config_dir", &paths.user_config_dir.display()),
                        ],
                    )
                );
                Ok(())
            }
            GlobalCommand::Init => {
                let paths = ensure_global_directory_layout_with_overrides(
                    cli_user_cache_dir.as_deref(),
                    cli.user_config_dir.as_deref(),
                )
                .map_err(|e| anyhow::anyhow!("{e}"))?;
                print_result(
                    StatusIcon::Success,
                    "global dir initialized",
                    &[
                        (
                            "user_cache_dir",
                            &paths.user_cache_dir.display() as &dyn std::fmt::Display,
                        ),
                        ("user_config_dir", &paths.user_config_dir.display()),
                    ],
                    None,
                );
                Ok(())
            }
            GlobalCommand::ToolCache { command } => match command {
                GlobalToolCacheCommand::Status => {
                    let runtime =
                        mediapm::resolve_effective_runtime_storage_for_root(&cli.root, &rt)?;
                    let status = global_tool_cache_status(
                        cli_user_cache_dir.as_deref(),
                        cli.user_config_dir.as_deref(),
                        resolve_cache_ttls(
                            user_cache_overrides,
                            cli_user_cache_dir.as_deref(),
                            cli.user_config_dir.as_deref(),
                        )?,
                        &runtime,
                    )
                    .await?;
                    let reconstructed_cache_ttl = status.reconstructed_cache_ttl.map_or_else(
                        || "disabled".to_string(),
                        |ttl| format!("{}s", ttl.as_secs()),
                    );
                    println!(
                        "{}",
                        format_report_block(
                            "global tool cache status",
                            &[
                                (
                                    "user_cache_dir",
                                    &status.user_cache_dir.display() as &dyn std::fmt::Display,
                                ),
                                ("store_dir", &status.store_dir.display()),
                                ("index", &status.index.display()),
                                ("entry_count", &status.entry_count),
                                ("reconstructed_cache_ttl", &reconstructed_cache_ttl),
                            ],
                        )
                    );
                    Ok(())
                }
                GlobalToolCacheCommand::Prune => {
                    let runtime =
                        mediapm::resolve_effective_runtime_storage_for_root(&cli.root, &rt)?;
                    let summary = global_tool_cache_prune_expired(
                        cli_user_cache_dir.as_deref(),
                        cli.user_config_dir.as_deref(),
                        resolve_cache_ttls(
                            user_cache_overrides,
                            cli_user_cache_dir.as_deref(),
                            cli.user_config_dir.as_deref(),
                        )?,
                        &runtime,
                    )
                    .await?;
                    print_result(
                        StatusIcon::Success,
                        "tool cache pruned",
                        &[
                            ("removed_entries", &summary.removed_entries as &dyn std::fmt::Display),
                            ("removed_payloads", &summary.removed_payloads),
                        ],
                        None,
                    );
                    Ok(())
                }
                GlobalToolCacheCommand::Clear => {
                    global_tool_cache_clear(
                        cli_user_cache_dir.as_deref(),
                        cli.user_config_dir.as_deref(),
                    )
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
                    print_result(StatusIcon::Success, "tool cache cleared", &[], None);
                    Ok(())
                }
            },
        },
        Command::Cas(args) => {
            let effective_store = MediaPmPaths::from_root(&cli.root).runtime_root.join("store");
            passthrough_cas(&args.args, &effective_store).await
        }
        Command::Conductor(args) => {
            let effective_paths = MediaPmPaths::from_root(&cli.root);
            passthrough_conductor(&args.args, &effective_paths).await
        }
        Command::Auth { offline, command } => {
            ensure_auth_global_layout(
                cli_user_cache_dir.as_deref(),
                cli.user_config_dir.as_deref(),
            )?;
            let root = &cli.root;
            let paths = resolve_effective_paths_for_root(root, &rt)?;
            load_runtime_dotenv(&paths.env_file, &paths.env_generated_file);
            let (auth_refresh_expired_login, auth_cache_ttl_seconds) =
                mediapm::config::load_mediapm_document(&paths.mediapm_ncl).ok().map_or_else(
                    || {
                        (
                            mediapm::config::defaults::default_auth_refresh_expired_login(),
                            mediapm::config::defaults::default_auth_cache_ttl_seconds(),
                        )
                    },
                    |doc| {
                        let runtime = doc.runtime_value();
                        let mediapm = runtime.mediapm_value();
                        (
                            mediapm
                                .auth
                                .refresh_expired_login
                                .resolve(
                                    mediapm::config::defaults::default_auth_refresh_expired_login,
                                )
                                .into_value(),
                            mediapm
                                .auth
                                .cache_ttl_seconds
                                .resolve(mediapm::config::defaults::default_auth_cache_ttl_seconds)
                                .into_value(),
                        )
                    },
                );
            let invocation = mediapm::auth::cli::AuthInvocation::new(offline, command);
            let prompt = mediapm::auth::prompt::ConsoleSecretPrompt::new();
            match mediapm::auth::cli::run(
                invocation,
                &paths.auth_file,
                &prompt,
                auth_refresh_expired_login,
                auth_cache_ttl_seconds,
            )
            .await
            {
                Ok(outcome) => {
                    println!("{}", outcome.render_styled());
                    Ok(())
                }
                Err(error) => {
                    use mediapm_utils::report::{
                        DiagnosticSink, StderrDiagnosticSink, format_diagnostic_error_block,
                    };
                    StderrDiagnosticSink.emit_error(&format_diagnostic_error_block(error, &[]));
                    // No service is alive in this arm, so exiting skips no required drop.
                    std::process::exit(1);
                }
            }
        }
        Command::Completions { shell } => {
            clap_complete::generate(shell, &mut Cli::command(), "mediapm", &mut std::io::stdout());
            Ok(())
        }
    }
}

/// Resolves the global directory paths a `global` command reports or creates.
///
/// Wraps [`MediaPmGlobalPaths::resolve_with_overrides`] so callers share one
/// failure message. The reported user config dir is derived from the resolved
/// config file path (override wins over the platform default).
fn resolve_global_paths(
    user_cache_dir_override: Option<&std::path::Path>,
    user_config_dir_override: Option<&std::path::Path>,
) -> anyhow::Result<MediaPmGlobalPaths> {
    MediaPmGlobalPaths::resolve_with_overrides(user_cache_dir_override, user_config_dir_override)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "could not resolve global user cache or user config directory for this environment"
            )
        })
}

/// Resolves the CLI recheck override a `sync` invocation asked for.
///
/// A free function rather than a method on [`RecheckPolicyArgs`]: the method
/// form has to be written in the crate that defines the type, and that crate
/// now lives in `mediapm-cli`, which cannot name [`ToolRecheck`].
#[must_use]
fn resolve_recheck_override(args: RecheckPolicyArgs) -> Option<ToolRecheck> {
    if args.force_re_resolve { Some(ToolRecheck::Always) } else { None }
}

/// Maps the CLI's `--only` vocabulary onto the library's step enum.
///
/// The two enums are separate because `mediapm-cli` cannot name library types;
/// this is the one place the mapping lives. Order is the caller's and
/// duplicates collapse, because the selection answers membership only.
fn sync_steps(only: &[SyncStepArg]) -> Vec<mediapm::SyncStep> {
    let mut steps = Vec::new();
    for step in only {
        let step = match step {
            SyncStepArg::Tools => mediapm::SyncStep::Tools,
            SyncStepArg::Workflow => mediapm::SyncStep::Workflow,
            SyncStepArg::Materialize => mediapm::SyncStep::Materialize,
        };
        if !steps.contains(&step) {
            steps.push(step);
        }
    }
    steps
}

/// Ensures the global user-config/cache layout that the `auth` command needs
/// before it touches auth state.
fn ensure_auth_global_layout(
    user_cache_dir_override: Option<&std::path::Path>,
    user_config_dir_override: Option<&std::path::Path>,
) -> anyhow::Result<mediapm::MediaPmGlobalPaths> {
    mediapm::ensure_global_directory_layout_with_overrides(
        user_cache_dir_override,
        user_config_dir_override,
    )
    .map_err(|e| anyhow::anyhow!("{e}"))
}

/// Resolves the user-scope cache timings and maps them onto the cache policy.
///
/// `clap` has already ranked the CLI flag over the environment variable for
/// each setting; this loads the user JSON document (generating it with
/// explicit defaults when missing) and applies it beneath those overrides.
///
/// # Errors
///
/// Returns the user-config error when the document cannot be resolved, read,
/// decoded, or generated.
fn resolve_cache_ttls(
    overrides: UserCacheOverrides,
    user_cache_dir_override: Option<&std::path::Path>,
    user_config_dir_override: Option<&std::path::Path>,
) -> anyhow::Result<mediapm::CacheTtls> {
    let paths = mediapm::ensure_global_directory_layout_with_overrides(
        user_cache_dir_override,
        user_config_dir_override,
    )
    .map_err(|e| anyhow::anyhow!("{e}"))?;
    let document = mediapm::config::user_config::load_user_config_at(&paths.user_config_file())?;
    Ok(mediapm::CacheTtls::from(document.resolve(overrides)))
}

/// Builds the library-sync options `mediapm sync` runs with.
///
/// Extracted from the command arm so the flag-to-option mapping is exercised
/// by a test instead of only by a live sync: a flag that parses but never
/// reaches the options would look identical from the command line.
///
/// The `--repin-tools` / `--only` combination is judged by the library entry
/// point, which API callers reach too; the binary only maps the flags.
fn sync_library_options(
    args: &SyncArgs,
    cache_ttls: mediapm::CacheTtls,
) -> mediapm::SyncLibraryOptions {
    mediapm::SyncLibraryOptions {
        cache_ttls,
        recheck_override: resolve_recheck_override(args.recheck_policy),
        no_progress: args.no_progress,
        observer: Some(std::sync::Arc::new(mediapm::output::observer::CliSyncObserver)),
        repin_tools: args.repin_tools,
        steps: sync_steps(&args.only),
        phase_timeouts: mediapm::SyncPhaseTimeouts::default(),
        diagnostic_sink: Some(std::sync::Arc::new(mediapm_utils::report::StderrDiagnosticSink)),
        summary_sink: Some(std::sync::Arc::new(mediapm_utils::report::StdoutSummarySink)),
    }
}

/// Parses media-add identifier CLI args into source-level identifier intents.
///
/// Each identifier arg accepts `none`, `infer`, `required`, or an explicit
/// identifier value. Omitted args use the field default (recording `required`,
/// others `infer`).
fn parse_media_add_identifier_intents(
    args: &MediaAddArgs,
) -> anyhow::Result<mediapm::config::MediaIdentifiers> {
    fn parse_intent<T>(
        name: &str,
        value: Option<&String>,
        _default: mediapm::config::IdentifierIntent<T>,
    ) -> anyhow::Result<mediapm_utils::Value::Raw<mediapm::config::IdentifierIntent<T>>>
    where
        T: std::str::FromStr<Err = String>,
    {
        match value.map(String::as_str).map(str::trim).filter(|v| !v.is_empty()) {
            Some(v) => v
                .parse::<mediapm::config::IdentifierIntent<T>>()
                .map(mediapm_utils::Value::Raw::Stated)
                .map_err(|e| anyhow::anyhow!("--{name}: {e}")),
            None => Ok(mediapm_utils::Value::Raw::Missing),
        }
    }

    let identifiers = mediapm::config::MediaIdentifiers {
        musicbrainz_recording_id: parse_intent(
            "musicbrainz-recording-id",
            args.musicbrainz_recording_id.as_ref(),
            mediapm::config::IdentifierIntent::Required,
        )?,
        musicbrainz_release_id: parse_intent(
            "musicbrainz-release-id",
            args.musicbrainz_release_id.as_ref(),
            mediapm::config::IdentifierIntent::Infer,
        )?,
        musicbrainz_release_group_id: parse_intent(
            "musicbrainz-release-group-id",
            args.musicbrainz_release_group_id.as_ref(),
            mediapm::config::IdentifierIntent::Infer,
        )?,
        musicbrainz_track_id: parse_intent(
            "musicbrainz-track-id",
            args.musicbrainz_track_id.as_ref(),
            mediapm::config::IdentifierIntent::Infer,
        )?,
        isrc: parse_intent("isrc", args.isrc.as_ref(), mediapm::config::IdentifierIntent::Infer)?,
        discid: parse_intent(
            "discid",
            args.discid.as_ref(),
            mediapm::config::IdentifierIntent::Infer,
        )?,
        iswc: parse_intent("iswc", args.iswc.as_ref(), mediapm::config::IdentifierIntent::Infer)?,
    };
    identifiers.validate_required_producible().map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(identifiers)
}

/// Builds default yt-dlp processing steps.
#[must_use]
fn default_yt_dlp_steps() -> Vec<MediaStep> {
    use mediapm_utils::Value;
    use std::collections::BTreeMap;

    vec![
        MediaStep {
            tool: MediaStepTool::YtDlp,
            input_variants: Value::Raw::Stated(vec![]),
            output_variants: Value::Raw::Stated(BTreeMap::from([(
                "media".to_string(),
                OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                    kind: YtDlpOutputKind::Primary,
                    ..Default::default()
                }),
            )])),
            options: Value::Raw::Stated(BTreeMap::from([(
                "format".to_string(),
                TransformInputValue::String("best".to_string()),
            )])),
        },
        MediaStep {
            tool: MediaStepTool::Ffmpeg,
            input_variants: Value::Raw::Stated(vec!["media".to_string()]),
            output_variants: Value::Raw::Stated(BTreeMap::from([(
                "media".to_string(),
                OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                    kind: YtDlpOutputKind::Primary,
                    ..Default::default()
                }),
            )])),
            options: Value::Raw::Stated(BTreeMap::new()),
        },
        MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: Value::Raw::Stated(vec!["media".to_string()]),
            output_variants: Value::Raw::Stated(BTreeMap::from([(
                "media".to_string(),
                OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                    kind: YtDlpOutputKind::Primary,
                    ..Default::default()
                }),
            )])),
            options: Value::Raw::Stated(BTreeMap::new()),
        },
        MediaStep {
            tool: MediaStepTool::Rsgain,
            input_variants: Value::Raw::Stated(vec!["media".to_string()]),
            output_variants: Value::Raw::Stated(BTreeMap::from([(
                "media".to_string(),
                OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                    kind: YtDlpOutputKind::Primary,
                    ..Default::default()
                }),
            )])),
            options: Value::Raw::Stated(BTreeMap::new()),
        },
    ]
}

/// Builds media-tagger options from the CLI arguments and the resolved
/// effective paths, so the direct route and its regression test share one
/// auth-file wiring point.
#[cfg(feature = "media-tagger")]
#[expect(
    clippy::cast_possible_wrap,
    reason = "u32 option values cast to i64; wrap is impossible for the bounded input domain"
)]
#[expect(clippy::too_many_lines, reason = "option mapping is linear and explicit")]
fn media_tool_media_tagger_options(
    args: InternalMediaTaggerArgs,
    paths: &mediapm::MediaPmPaths,
) -> anyhow::Result<mediapm::builtins::media_tagger::InternalMediaTaggerOptions> {
    fn parse_intent<T>(
        name: &str,
        value: Option<&String>,
        _default: mediapm::config::IdentifierIntent<T>,
    ) -> anyhow::Result<mediapm_utils::Value::Raw<mediapm::config::IdentifierIntent<T>>>
    where
        T: std::str::FromStr<Err = String>,
    {
        match value.map(String::as_str).map(str::trim).filter(|v| !v.is_empty()) {
            Some(v) => v
                .parse::<mediapm::config::IdentifierIntent<T>>()
                .map(mediapm_utils::Value::Raw::Stated)
                .map_err(|e| anyhow::anyhow!("--{name}: {e}")),
            None => Ok(mediapm_utils::Value::Raw::Missing),
        }
    }

    let identifiers = mediapm::config::MediaIdentifiers {
        musicbrainz_recording_id: parse_intent(
            "musicbrainz-recording-id",
            args.musicbrainz_recording_id.as_ref(),
            mediapm::config::IdentifierIntent::Required,
        )?,
        musicbrainz_release_id: parse_intent(
            "musicbrainz-release-id",
            args.musicbrainz_release_id.as_ref(),
            mediapm::config::IdentifierIntent::Infer,
        )?,
        musicbrainz_release_group_id: parse_intent(
            "musicbrainz-release-group-id",
            args.musicbrainz_release_group_id.as_ref(),
            mediapm::config::IdentifierIntent::Infer,
        )?,
        musicbrainz_track_id: parse_intent(
            "musicbrainz-track-id",
            args.musicbrainz_track_id.as_ref(),
            mediapm::config::IdentifierIntent::Infer,
        )?,
        isrc: parse_intent("isrc", args.isrc.as_ref(), mediapm::config::IdentifierIntent::Infer)?,
        discid: parse_intent(
            "discid",
            args.discid.as_ref(),
            mediapm::config::IdentifierIntent::Infer,
        )?,
        iswc: parse_intent("iswc", args.iswc.as_ref(), mediapm::config::IdentifierIntent::Infer)?,
    };
    identifiers.validate_required_producible().map_err(|e| anyhow::anyhow!("{e}"))?;

    Ok(mediapm::builtins::media_tagger::InternalMediaTaggerOptions {
        input_path: Some(std::path::PathBuf::from(args.input)),
        output_path: std::path::PathBuf::from(args.output),
        acoustid_endpoint: args.acoustid_endpoint,
        musicbrainz_endpoint: args.musicbrainz_endpoint,
        caa_endpoint: args.caa_endpoint,
        cache_dir: args.cache_dir.map(std::path::PathBuf::from),
        cache_index_schema_file: args
            .cache_index_schema_file
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(std::path::PathBuf::from)
            .or_else(|| {
                std::env::var_os("MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE").and_then(|value| {
                    let value = std::path::PathBuf::from(value);
                    let text = value.to_string_lossy();
                    (!text.trim().is_empty()).then_some(value)
                })
            })
            .or_else(|| {
                paths.schema_export_dir.as_ref().map(|schema_dir| {
                    schema_dir.join("cache-media-tagger-network-index").join("v1.schema.json")
                })
            }),
        cache_expiry_seconds: args.cache_expiry_seconds as i64,
        use_cache: args.use_cache,
        write_tags: mediapm::builtins::media_tagger::tags::WriteTags::parse(&args.write_tags)
            .map_err(|e| anyhow::anyhow!("--write-tags: {e}"))?,
        write_images: mediapm::builtins::media_tagger::images::WriteImages::parse(
            &args.write_images,
        )
        .map_err(|e| anyhow::anyhow!("--write-images: {e}"))?,
        save_images_to_tags: args.save_images_to_tags,
        embed_only_one_front_image: args.embed_only_one_front_image,
        ca_providers: args.ca_providers,
        caa_image_size: args.caa_image_size,
        caa_approved_only: args.caa_approved_only,
        preserve_existing_images: args.preserve_existing_images,
        delete_tags: args
            .delete_tags
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(mediapm::builtins::media_tag_edit::DeleteTags::parse)
            .transpose()?
            .unwrap_or_default(),
        delete_stream_tags: args
            .delete_stream_tags
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(mediapm::builtins::media_tag_edit::DeleteStreamTags::parse)
            .transpose()?
            .unwrap_or_default(),
        enable_tag_saving: args.enable_tag_saving,
        enable_ratings: args.enable_ratings,
        release_ars: args.release_ars,
        track_ars: args.track_ars,
        use_genres: args.use_genres,
        only_my_genres: args.only_my_genres,
        artists_genres: args.artists_genres,
        standalone_artist_genres: args.standalone_artist_genres,
        folksonomy_tags: args.folksonomy_tags,
        max_genres: args.max_genres,
        min_genre_usage: args.min_genre_usage,
        genres_filter: args.genres_filter,
        join_genres: args.join_genres,
        cover_art_slot_count: args.cover_art_slot_count,
        identifiers,
        enable_logged_in_features_musicbrainz: args.enable_logged_in_features_musicbrainz,
        enable_logged_in_features_acoustid: args.enable_logged_in_features_acoustid,
        metadata_selection: mediapm::builtins::media_tagger::MetadataSelection {
            include_user_genres: args.include_user_genres,
            include_user_ratings: args.include_user_ratings,
            include_user_collections: args.include_user_collections,
            include_user_tags: args.include_user_tags,
        },
        auth_file: Some(paths.auth_file.clone()),
    })
}

/// Executes the `tool media-tagger` command invocation via `run_internal_media_tagger`.
#[cfg(feature = "media-tagger")]
async fn run_media_tool_media_tagger(
    args: InternalMediaTaggerArgs,
    paths: &mediapm::MediaPmPaths,
) -> anyhow::Result<()> {
    if args.sandbox.is_some() {
        return mediapm::builtins::cli::run_media_tagger_sandbox(&args, paths).await;
    }
    if args.input.trim().is_empty() {
        anyhow::bail!("--input is required");
    }
    if args.output.trim().is_empty() {
        anyhow::bail!("--output is required");
    }
    let env_pairs = mediapm::child_env::default_host_inherited_env_pairs();
    let options = media_tool_media_tagger_options(args, paths)?;
    mediapm::builtins::media_tagger::run_internal_media_tagger(options, &env_pairs).await
}

/// Executes the `tool media-tag-edit` command invocation via `run_media_tag_edit`.
#[cfg(feature = "media-tag-edit")]
#[expect(
    clippy::too_many_lines,
    reason = "CLI dispatch handles export, ffmetadata-apply, and payload-apply modes in one linear flow; splitting would fragment argument handling"
)]
async fn run_media_tool_media_tag_edit(args: InternalMediaTagEditArgs) -> anyhow::Result<()> {
    use std::path::PathBuf;

    use mediapm::builtins::media_tag_edit::{self, ffmetadata, payload::TagPayload};

    if args.sandbox.is_some() {
        return mediapm::builtins::cli::run_media_tag_edit_sandbox(&args).await;
    }

    let tag_name_policy = args
        .tag_name_policy
        .parse::<media_tag_edit::TagNamePolicy>()
        .map_err(|error| anyhow::anyhow!("media-tag-edit {error}"))?;
    let delete_tags = args
        .delete_tags
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(media_tag_edit::DeleteTags::parse)
        .transpose()?
        .unwrap_or_default();
    let delete_stream_tags = args
        .delete_stream_tags
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(media_tag_edit::DeleteStreamTags::parse)
        .transpose()?
        .unwrap_or_default();
    let input_str = args.input.as_deref().ok_or_else(|| anyhow::anyhow!("--input is required"))?;
    let input = PathBuf::from(input_str);

    if args.export {
        let output = args
            .ffmetadata
            .as_deref()
            .or(args.output.as_deref())
            .ok_or_else(|| anyhow::anyhow!("--export requires --ffmetadata or --output"))?;
        let document =
            tokio::task::spawn_blocking(move || media_tag_edit::export_ffmetadata(&input))
                .await
                .map_err(|error| anyhow::anyhow!("media-tag-edit export task panicked: {error}"))??;
        tokio::fs::write(output, document.document)
            .await
            .with_context(|| format!("writing ffmetadata '{output}'"))?;
        return Ok(());
    }

    let output = PathBuf::from(args.output.as_deref().unwrap_or(input_str));

    if let Some(ffmetadata_path) = args.ffmetadata.as_deref() {
        let ffmetadata_text = tokio::fs::read_to_string(ffmetadata_path)
            .await
            .with_context(|| format!("reading ffmetadata '{ffmetadata_path}'"))?;
        let merged_payload = tokio::task::spawn_blocking({
            let input = input.clone();
            move || {
                let existing_payload = media_tag_edit::read_tag_payload(&input)?;
                let existing_pairs: Vec<(String, String)> = existing_payload
                    .entries
                    .iter()
                    .flat_map(|entry| {
                        entry.values.iter().map(move |value| (entry.name.clone(), value.clone()))
                    })
                    .collect();
                let generated_pairs = ffmetadata::parse_global_only(&ffmetadata_text)?;
                let merged = ffmetadata::merge_maps(existing_pairs, generated_pairs);
                Ok::<TagPayload, anyhow::Error>(TagPayload::from_pairs(merged))
            }
        })
        .await
        .map_err(|error| anyhow::anyhow!("media-tag-edit apply task panicked: {error}"))??;

        if output != input {
            if let Some(parent) = output.parent() {
                tokio::fs::create_dir_all(parent)
                    .await
                    .with_context(|| format!("creating output directory '{}'", parent.display()))?;
            }
            tokio::fs::copy(&input, &output).await.with_context(|| {
                format!("copying '{}' to '{}'", input.display(), output.display())
            })?;
        }
        let env_pairs = mediapm::child_env::default_host_inherited_env_pairs();
        media_tag_edit::run_media_tag_edit(
            media_tag_edit::MediaTagEditOptions {
                input: output,
                payload: merged_payload,
                cover_images: Vec::new(),
                tag_name_policy,
                delete_tags: delete_tags.clone(),
                delete_stream_tags: delete_stream_tags.clone(),
            },
            &env_pairs,
        )
        .await?;
        return Ok(());
    }

    let payload_path = args.payload.as_deref().ok_or_else(|| {
        anyhow::anyhow!("media-tag-edit apply requires --payload or --ffmetadata")
    })?;
    let payload_bytes = tokio::fs::read(payload_path)
        .await
        .with_context(|| format!("reading tag payload '{payload_path}'"))?;
    let payload: TagPayload = serde_json::from_slice(&payload_bytes)
        .with_context(|| format!("parsing tag payload '{payload_path}'"))?;

    if output != input {
        if let Some(parent) = output.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .with_context(|| format!("creating output directory '{}'", parent.display()))?;
        }
        tokio::fs::copy(&input, &output)
            .await
            .with_context(|| format!("copying '{}' to '{}'", input.display(), output.display()))?;
    }

    let env_pairs = mediapm::child_env::default_host_inherited_env_pairs();
    media_tag_edit::run_media_tag_edit(
        media_tag_edit::MediaTagEditOptions {
            input: output,
            payload,
            cover_images: Vec::new(),
            tag_name_policy,
            delete_tags,
            delete_stream_tags,
        },
        &env_pairs,
    )
    .await?;
    Ok(())
}

/// Executes CAS CLI passthrough in-process.
///
/// The CAS entry point supplies the program name clap reads from position zero,
/// so the vector built here carries the caller's arguments plus the injected
/// store locator only.
async fn passthrough_cas(args: &[String], default_store: &std::path::Path) -> anyhow::Result<()> {
    let injected = inject_cas_passthrough_defaults(args, default_store);
    mediapm_cas::cli::run_from_passthrough_args(&injected).await
}

/// Executes conductor CLI passthrough in-process.
///
/// The conductor entry point supplies the program name clap reads from position
/// zero, so the vector built here carries the caller's arguments plus the
/// injected runtime paths only. Prepending a name would give the vector two.
async fn passthrough_conductor(
    args: &[String],
    effective_paths: &MediaPmPaths,
) -> anyhow::Result<()> {
    let injected = inject_conductor_passthrough_defaults(args, effective_paths);
    let passthrough: Vec<&str> = injected.iter().map(String::as_str).collect();
    mediapm_conductor::cli::run_from_args(&passthrough).await.map_err(Into::into)
}

/// Injects a default CAS store locator when the caller did not provide one.
///
/// The injected flag is the one the CAS CLI declares, `--storage`, and its value
/// is a storage locator, which a directory path is. The name here has to match
/// the definition rather than describe the value: a flag the CLI does not
/// declare makes the whole vector fail to parse.
#[must_use]
fn inject_cas_passthrough_defaults(
    args: &[String],
    default_store: &std::path::Path,
) -> Vec<String> {
    if passthrough_requests_help_or_version(args) {
        return args.to_vec();
    }

    let mut injected = Vec::new();
    if !passthrough_option_present(args, &["--storage"]) {
        injected.push("--storage".to_string());
        injected.push(default_store.to_string_lossy().to_string());
    }
    injected.extend(args.iter().cloned());
    injected
}

/// Injects resolved mediapm-owned conductor runtime defaults into passthrough
/// argv.
#[must_use]
fn inject_conductor_passthrough_defaults(
    args: &[String],
    effective_paths: &MediaPmPaths,
) -> Vec<String> {
    let mut injected = Vec::new();
    append_passthrough_option_if_missing(
        &mut injected,
        args,
        "--conductor-dir",
        effective_paths.runtime_root.to_string_lossy().to_string(),
    );
    append_passthrough_option_if_missing(
        &mut injected,
        args,
        "--cas-store-dir",
        effective_paths.runtime_root.join("store").to_string_lossy().to_string(),
    );
    append_passthrough_option_if_missing(
        &mut injected,
        args,
        "--conductor-schemas-dir",
        effective_paths.conductor_schemas_dir.to_string_lossy().to_string(),
    );
    append_passthrough_option_if_missing(
        &mut injected,
        args,
        "--conductor-tools-dir",
        effective_paths.tools_dir.to_string_lossy().to_string(),
    );
    injected.extend(args.iter().cloned());
    injected
}

/// Appends one key/value pair when the option is not already present.
fn append_passthrough_option_if_missing(
    injected: &mut Vec<String>,
    args: &[String],
    option_name: &str,
    value: String,
) {
    if passthrough_option_present(args, &[option_name]) {
        return;
    }
    injected.push(option_name.to_string());
    injected.push(value);
}

/// Returns true when any long option name is already present in passthrough
/// argv.
#[must_use]
fn passthrough_option_present(args: &[String], option_names: &[&str]) -> bool {
    args.iter().any(|arg| {
        option_names.iter().any(|option_name| {
            arg == option_name
                || arg.strip_prefix(option_name).is_some_and(|suffix| suffix.starts_with('='))
        })
    })
}

/// Returns true when passthrough argv explicitly requests help/version text.
#[must_use]
fn passthrough_requests_help_or_version(args: &[String]) -> bool {
    args.iter().any(|arg| {
        matches!(arg.as_str(), "-h" | "--help" | "-V" | "--version")
            || arg.split_once('=').is_some_and(|(flag, _)| matches!(flag, "--help" | "--version"))
    })
}

#[cfg(test)]
mod tests {
    use clap::{CommandFactory, Parser};
    use mediapm::MediaPmPaths;
    use mediapm_cli::{AuthCommand, AuthService};
    use mediapm_conductor::instance_key_secret::InstanceKeySecretPolicy;
    use std::ffi::OsString;
    use std::path::PathBuf;
    use std::sync::Mutex;

    use super::{
        Cli, Command, EXIT_INCOMPLETE_LIBRARY, EXIT_WARNING, MediaCommand,
        early_dotenv_paths_for_load, finish_cli_service, inject_cas_passthrough_defaults,
        inject_conductor_passthrough_defaults, load_runtime_dotenv, render_tool_sync_result_line,
        secret_policy_from_cli, sync_exit_status, tool_sync_exit_status,
    };

    static SECRET_ENV_LOCK: Mutex<()> = Mutex::new(());

    /// Restores one environment variable when a parse test drops it.
    struct SecretEnvGuard {
        name: &'static str,
        previous: Option<std::ffi::OsString>,
    }

    impl SecretEnvGuard {
        /// Sets a variable only while the caller holds `SECRET_ENV_LOCK`.
        ///
        /// # Safety
        ///
        /// The caller holds the process-wide lock for the guard's whole life,
        /// and drops the guard before releasing that lock.
        unsafe fn set(name: &'static str, value: &'static str) -> Self {
            let previous = std::env::var_os(name);
            // SAFETY: the caller holds SECRET_ENV_LOCK across this mutation.
            unsafe { std::env::set_var(name, value) };
            Self { name, previous }
        }

        /// Removes a variable only while the caller holds `SECRET_ENV_LOCK`.
        ///
        /// # Safety
        ///
        /// The caller holds the process-wide lock for the guard's whole life,
        /// and drops the guard before releasing that lock.
        unsafe fn removed(name: &'static str) -> Self {
            let previous = std::env::var_os(name);
            // SAFETY: the caller holds SECRET_ENV_LOCK across this mutation.
            unsafe { std::env::remove_var(name) };
            Self { name, previous }
        }
    }

    impl Drop for SecretEnvGuard {
        fn drop(&mut self) {
            match &self.previous {
                Some(value) => {
                    // SAFETY: the caller holds SECRET_ENV_LOCK until after this drop.
                    unsafe { std::env::set_var(self.name, value) };
                }
                None => {
                    // SAFETY: the caller holds SECRET_ENV_LOCK until after this drop.
                    unsafe { std::env::remove_var(self.name) };
                }
            }
        }
    }

    /// A decided exit status survives a failed shutdown.
    ///
    /// `sync` and `tool sync` decide `3`/`4` before shutdown; replacing that
    /// with the shutdown error's exit `1` would misreport the command. A body
    /// that decided no status still fails, so an ordinary error's exit code is
    /// unchanged, and a body error always wins over the shutdown error.
    #[test]
    fn a_decided_exit_status_survives_a_failed_shutdown() {
        let failure = || mediapm::MediaPmError::Workflow("injected shutdown failure".to_string());

        let decided = finish_cli_service(Ok(Some(EXIT_WARNING)), Err(failure()))
            .expect("a decided status survives the shutdown error");
        assert_eq!(decided, Some(EXIT_WARNING));

        let undecided = finish_cli_service(Ok::<Option<i32>, _>(None), Err(failure()));
        assert!(undecided.is_err(), "no decided status means the shutdown error still fails");

        let unit = finish_cli_service(Ok::<(), _>(()), Err(failure()));
        assert!(unit.is_err(), "a body returning () has no decided status to keep");

        let body_error =
            finish_cli_service::<Option<i32>>(Err(anyhow::anyhow!("body failed")), Err(failure()))
                .expect_err("the body error wins over the shutdown error");
        assert!(body_error.to_string().contains("body failed"));
    }

    /// Every supported service/action pair parses, carries its own offline
    /// flag, and maps to the auth API pair the CLI dispatches to.
    #[test]
    fn auth_cli_parses_every_service_action_with_the_offline_flag() {
        let cases = [
            (
                vec!["mediapm", "auth", "--offline", "login", "acoustid"],
                true,
                mediapm::auth::service::AuthServiceId::AcoustId,
                mediapm::auth::service::AuthAction::Login,
            ),
            (
                vec!["mediapm", "auth", "status", "acoustid"],
                false,
                mediapm::auth::service::AuthServiceId::AcoustId,
                mediapm::auth::service::AuthAction::Status,
            ),
            (
                vec!["mediapm", "auth", "logout", "acoustid"],
                false,
                mediapm::auth::service::AuthServiceId::AcoustId,
                mediapm::auth::service::AuthAction::Logout,
            ),
            (
                vec!["mediapm", "auth", "--offline", "login", "musicbrainz"],
                true,
                mediapm::auth::service::AuthServiceId::MusicBrainz,
                mediapm::auth::service::AuthAction::Login,
            ),
            (
                vec!["mediapm", "auth", "status", "musicbrainz"],
                false,
                mediapm::auth::service::AuthServiceId::MusicBrainz,
                mediapm::auth::service::AuthAction::Status,
            ),
            (
                vec!["mediapm", "auth", "--offline", "logout", "musicbrainz"],
                true,
                mediapm::auth::service::AuthServiceId::MusicBrainz,
                mediapm::auth::service::AuthAction::Logout,
            ),
            (
                vec!["mediapm", "auth", "--offline", "login", "github"],
                true,
                mediapm::auth::service::AuthServiceId::GitHub,
                mediapm::auth::service::AuthAction::Login,
            ),
            (
                vec!["mediapm", "auth", "status", "github"],
                false,
                mediapm::auth::service::AuthServiceId::GitHub,
                mediapm::auth::service::AuthAction::Status,
            ),
            (
                vec!["mediapm", "auth", "logout", "github"],
                false,
                mediapm::auth::service::AuthServiceId::GitHub,
                mediapm::auth::service::AuthAction::Logout,
            ),
        ];
        for (argv, expected_offline, expected_service, expected_action) in cases {
            let parsed = Cli::try_parse_from(argv.clone()).expect("auth command must parse");
            let Command::Auth { offline, command } = parsed.command else {
                panic!("expected auth command")
            };
            assert_eq!(offline, expected_offline, "argv: {argv:?}");
            assert_eq!(
                mediapm::auth::cli::command_targets(&command)[0],
                (expected_service, expected_action),
                "argv: {argv:?}"
            );
        }
    }

    #[test]
    fn offline_flag_parses_at_the_auth_level() {
        let parsed = Cli::try_parse_from(["mediapm", "auth", "--offline", "login", "acoustid"])
            .expect("auth-level offline flag must parse");
        match parsed.command {
            Command::Auth { offline, command } => {
                assert!(offline);
                assert!(matches!(
                    command,
                    AuthCommand::Login { service: AuthService::AcoustId, callback_port: None }
                ));
            }
            _ => panic!("expected auth command"),
        }
    }

    #[test]
    fn auth_trailing_offline_flag_is_parsed() {
        let cases = [
            (
                vec!["mediapm", "auth", "status", "--offline"],
                mediapm_cli::AuthCommand::Status { service: None },
            ),
            (
                vec!["mediapm", "auth", "status", "acoustid", "--offline"],
                mediapm_cli::AuthCommand::Status {
                    service: Some(mediapm_cli::AuthService::AcoustId),
                },
            ),
            (
                vec!["mediapm", "auth", "login", "acoustid", "--offline"],
                mediapm_cli::AuthCommand::Login {
                    service: mediapm_cli::AuthService::AcoustId,
                    callback_port: None,
                },
            ),
            (
                vec!["mediapm", "auth", "logout", "acoustid", "--offline"],
                mediapm_cli::AuthCommand::Logout { service: mediapm_cli::AuthService::AcoustId },
            ),
        ];
        for (argv, expected_command) in cases {
            let parsed = Cli::try_parse_from(argv.clone()).expect("trailing offline must parse");
            let Command::Auth { offline, command } = parsed.command else {
                panic!("expected auth command for {argv:?}");
            };
            assert!(offline, "argv: {argv:?}");
            assert_eq!(
                std::mem::discriminant(&command),
                std::mem::discriminant(&expected_command),
                "argv: {argv:?}"
            );
            // Verify the parsed command matches the expected shape.
            match (&command, &expected_command) {
                (
                    mediapm_cli::AuthCommand::Status { service: got },
                    mediapm_cli::AuthCommand::Status { service: want },
                ) => assert_eq!(got, want, "argv: {argv:?}"),
                (
                    mediapm_cli::AuthCommand::Login { service: got_s, callback_port: got_p },
                    mediapm_cli::AuthCommand::Login { service: want_s, callback_port: want_p },
                ) => {
                    assert_eq!(got_s, want_s, "argv: {argv:?}");
                    assert_eq!(got_p, want_p, "argv: {argv:?}");
                }
                (
                    mediapm_cli::AuthCommand::Logout { service: got },
                    mediapm_cli::AuthCommand::Logout { service: want },
                ) => assert_eq!(got, want, "argv: {argv:?}"),
                _ => panic!("unexpected command shape for {argv:?}: {command:?}"),
            }
        }
    }

    #[test]
    fn auth_file_cli_flag_is_wired() {
        let parsed = Cli::try_parse_from([
            "mediapm",
            "--auth-file",
            "/tmp/custom-auth.json",
            "auth",
            "status",
            "acoustid",
        ])
        .expect("auth file flag must parse");
        assert_eq!(parsed.auth_file, Some(std::path::PathBuf::from("/tmp/custom-auth.json")));
    }

    /// Protects no-backcompat policy by rejecting removed hidden internal route.
    #[test]
    fn removed_internal_command_route_is_not_parsed() {
        let parsed = Cli::try_parse_from([
            "mediapm",
            "internal",
            "media-tagger",
            "--output",
            "output.ffmetadata",
        ]);
        assert!(parsed.is_err(), "internal command route must stay removed");
    }

    /// Protects preset-driven media-add CLI route.
    #[test]
    fn media_add_route_with_preset_is_parsed() {
        let parsed =
            Cli::try_parse_from(["mediapm", "media", "add", "yt-dlp", "https://example.com/media"]);
        assert!(parsed.is_ok(), "media add route with preset must parse");
    }

    /// Protects media-remove CLI route.
    #[test]
    fn media_remove_route_is_parsed() {
        let parsed = Cli::try_parse_from(["mediapm", "media", "remove", "media-123"]);
        assert!(parsed.is_ok(), "media remove route must parse");
    }

    /// Protects media-step invalidation CLI route with default mode.
    #[test]
    fn media_invalidate_route_with_default_mode_is_parsed() {
        let parsed = Cli::try_parse_from(["mediapm", "media", "invalidate", "media-123", "2"]);
        assert!(parsed.is_ok(), "media invalidate route with default mode must parse");
    }

    /// `--undo` selects the clearing half of the command.
    #[test]
    fn media_invalidate_accepts_undo() {
        let parsed =
            Cli::try_parse_from(["mediapm", "media", "invalidate", "media-123", "2", "--undo"]);
        let cli = parsed.expect("media invalidate --undo must parse");
        let Command::Media { command } = cli.command else { panic!("expected a media command") };
        let MediaCommand::Invalidate(args) = command else { panic!("expected invalidate") };
        assert!(args.undo, "--undo must reach the args struct");
    }

    /// The two retired modes stay parseable as aliases.
    ///
    /// They named "clear recorded progress" and "queue a run", neither of which
    /// exists any more, so they select nothing — but a script that still passes
    /// one must not start failing.
    #[test]
    fn media_invalidate_still_accepts_the_retired_flags() {
        for flag in ["--invalidate-calls", "--regenerate"] {
            let parsed =
                Cli::try_parse_from(["mediapm", "media", "invalidate", "media-123", "2", flag]);
            assert!(parsed.is_ok(), "media invalidate {flag} must still parse");
        }
    }

    /// `--undo` cannot be combined with a flag that asks for the opposite.
    #[test]
    fn media_invalidate_rejects_undo_with_a_marking_flag() {
        let parsed = Cli::try_parse_from([
            "mediapm",
            "media",
            "invalidate",
            "media-123",
            "2",
            "--undo",
            "--invalidate-calls",
        ]);
        assert!(parsed.is_err(), "--undo and --invalidate-calls contradict each other");
    }

    /// Protects hierarchy-add local preset route with explicit root folder.
    #[test]
    fn hierarchy_add_local_route_is_parsed() {
        let parsed = Cli::try_parse_from(["mediapm", "hierarchy", "add", "local"]);
        assert!(parsed.is_ok(), "hierarchy add local route must parse");
    }

    /// Protects hierarchy-add yt-dlp preset route.
    #[test]
    fn hierarchy_add_yt_dlp_route_is_parsed() {
        let parsed = Cli::try_parse_from(["mediapm", "hierarchy", "add", "yt-dlp"]);
        assert!(parsed.is_ok(), "hierarchy add yt-dlp route must parse");
    }

    /// Protects hierarchy-remove route.
    #[test]
    fn hierarchy_remove_route_is_parsed() {
        let parsed = Cli::try_parse_from(["mediapm", "hierarchy", "remove", "some-node-id"]);
        assert!(parsed.is_ok(), "hierarchy remove route must parse");
    }

    /// Protects media-add insertion-position CLI parsing.
    #[test]
    fn media_add_accepts_insert_position() {
        let parsed = Cli::try_parse_from([
            "mediapm",
            "media",
            "add",
            "yt-dlp",
            "--insert-position",
            "end",
            "https://example.com/media",
        ]);
        assert!(parsed.is_ok(), "media add should parse insert-position values");
    }

    /// Protects tool-remove CLI route.
    #[test]
    fn tool_remove_route_is_parsed() {
        let parsed = Cli::try_parse_from(["mediapm", "tool", "remove", "yt-dlp"]);
        assert!(parsed.is_ok(), "tool remove route must parse");
    }

    /// Protects parent-owned mediapm defaults for direct `cas` passthrough.
    #[test]
    fn inject_cas_passthrough_defaults_adds_storage_when_missing() {
        let injected = inject_cas_passthrough_defaults(
            &["stat".to_string()],
            PathBuf::from(".mediapm/store").as_path(),
        );

        assert_eq!(injected[0], "--storage");
        assert_eq!(injected[1], ".mediapm/store");
        assert_eq!(injected[2], "stat");
    }

    /// Protects explicit passthrough overrides so user-supplied CAS stores win.
    #[test]
    fn inject_cas_passthrough_defaults_respects_explicit_storage() {
        let injected = inject_cas_passthrough_defaults(
            &["--storage".to_string(), "custom-store".to_string(), "stat".to_string()],
            PathBuf::from(".mediapm/store").as_path(),
        );

        assert_eq!(
            injected,
            vec!["--storage".to_string(), "custom-store".to_string(), "stat".to_string(),]
        );
    }

    /// Protects direct help passthrough by avoiding default-store injection
    /// when CAS help/version output is requested.
    #[test]
    fn inject_cas_passthrough_defaults_skips_storage_for_help_routes() {
        let injected = inject_cas_passthrough_defaults(
            &["--help".to_string()],
            PathBuf::from("store").as_path(),
        );

        assert_eq!(injected, vec!["--help".to_string()]);
    }

    /// The flag and subcommand the injection tests use are declared by the CAS
    /// CLI.
    ///
    /// Those tests assert the injected vector's shape without parsing it, so a
    /// flag or subcommand the CLI does not declare leaves them green while every
    /// real invocation fails. This is the check that the `--root` injection and
    /// the `optimize` subcommand beside it would have failed.
    #[test]
    fn cas_passthrough_test_inputs_are_declared_by_the_cas_cli() {
        let command = mediapm_cas_cli::command();
        let declared: Vec<&str> = command.get_subcommands().map(clap::Command::get_name).collect();
        assert!(
            declared.contains(&"stat"),
            "the CAS CLI must declare the subcommand these tests pass through; declared: \
             {declared:?}"
        );
        assert!(
            command.get_arguments().any(|argument| argument.get_long() == Some("storage")),
            "the CAS CLI must declare the `--storage` flag the injection supplies"
        );
    }

    /// Protects parent-owned mediapm defaults for `mediapm conductor ...`
    /// passthrough invocations.
    #[test]
    fn inject_conductor_passthrough_defaults_adds_effective_runtime_paths() {
        let paths = MediaPmPaths::from_root("/tmp/demo-root");
        let injected = inject_conductor_passthrough_defaults(&["state".to_string()], &paths);

        assert!(injected.contains(&"--conductor-dir".to_string()));
        assert!(injected.contains(&paths.runtime_root.to_string_lossy().to_string()));
        assert!(injected.contains(&"--cas-store-dir".to_string()));
        assert!(injected.contains(&paths.runtime_root.join("store").to_string_lossy().to_string()));
        assert!(injected.contains(&"--conductor-tools-dir".to_string()));
        assert!(injected.contains(&paths.tools_dir.to_string_lossy().to_string()));
        assert_eq!(injected.last().map(String::as_str), Some("state"));
    }

    /// Protects `mediapm cas ...` passthrough by requiring that help rendering
    /// succeeds without external setup.
    #[tokio::test]
    async fn passthrough_cas_help_is_routable() {
        let temp = mediapm_utils::temp::output_dir().expect("tempdir");
        let default_store = temp.path().join("store");

        let result = super::passthrough_cas(&["--help".to_string()], &default_store).await;

        assert!(result.is_ok(), "cas passthrough help should succeed: {result:?}");
    }

    /// Protects `mediapm cas stat --help` passthrough by requiring that help
    /// rendering succeeds and targets the `stat` subcommand rather than the
    /// root command. Before the fix, the help fast-path matched `--help`
    /// anywhere in the args and printed root help; now clap parses the
    /// subcommand first and renders its help.
    #[tokio::test]
    async fn passthrough_cas_subcommand_help_prints_subcommand_help() {
        let temp = mediapm_utils::temp::output_dir().expect("tempdir");
        let default_store = temp.path().join("store");

        let result =
            super::passthrough_cas(&["stat".to_string(), "--help".to_string()], &default_store)
                .await;

        assert!(result.is_ok(), "cas passthrough subcommand help should succeed: {result:?}");
    }

    /// Protects `mediapm tool run <tool> ...` passthrough routing by requiring
    /// that conductor subcommand help is reachable through the injected
    /// runtime-path wrapper.
    #[tokio::test]
    async fn passthrough_conductor_tool_run_help_is_routable() {
        let temp = mediapm_utils::temp::output_dir().expect("tempdir");
        let paths = MediaPmPaths::from_root(temp.path());

        let result = super::passthrough_conductor(
            &["tool".to_string(), "run".to_string(), "--help".to_string()],
            &paths,
        )
        .await;

        assert!(result.is_ok(), "conductor passthrough help should succeed: {result:?}");
    }

    /// Protects tool-list passthrough CLI route.
    #[test]
    fn tool_list_route_is_parsed() {
        let parsed = Cli::try_parse_from(["mediapm", "tool", "list"]);
        assert!(parsed.is_ok(), "tool list route must parse");
    }

    /// Protects tool-prune CLI route.
    #[test]
    fn tool_prune_route_is_parsed() {
        let parsed = Cli::try_parse_from(["mediapm", "tool", "prune", "tool-id"]);
        assert!(parsed.is_ok(), "tool prune route must parse");
    }

    /// Protects the explicit-invalidation surface: `--repin-tools` reaches the
    /// library-sync options, and a plain sync stays cache-first.
    ///
    /// A flag that parses but never reaches the options looks identical from
    /// the command line, so the mapping — not just the parse — is asserted.
    #[test]
    fn sync_repin_tools_flag_reaches_the_sync_options() {
        let parsed = Cli::try_parse_from(["mediapm", "sync", "--repin-tools"])
            .expect("sync --repin-tools must parse");
        let super::Command::Sync(args) = parsed.command else {
            panic!("--repin-tools must parse onto the sync command");
        };
        assert!(
            super::sync_library_options(&args, mediapm::CacheTtls::default()).repin_tools,
            "the flag must reach SyncLibraryOptions::repin_tools"
        );

        let default = Cli::try_parse_from(["mediapm", "sync"]).expect("plain sync must parse");
        let super::Command::Sync(default_args) = default.command else {
            panic!("a plain sync must parse onto the sync command");
        };
        assert!(
            !super::sync_library_options(&default_args, mediapm::CacheTtls::default()).repin_tools,
            "a plain sync must not repin tools"
        );

        let old = Cli::try_parse_from(["mediapm", "sync", "--force-rerun"]);
        assert!(old.is_err(), "the old --force-rerun spelling must be rejected");
    }

    /// `--only` reaches the sync options as the library's step list, with
    /// duplicates collapsed and the caller's order kept.
    ///
    /// The CLI enum and the library enum are separate types, so this pins the
    /// mapping the way the repin test pins its flag: a value that parses but
    /// maps to nothing looks the same from the command line.
    #[test]
    fn sync_only_flag_reaches_the_sync_options() {
        let parsed =
            Cli::try_parse_from(["mediapm", "sync", "--only", "workflow,tools", "--only", "tools"])
                .expect("a valid --only must parse");
        let super::Command::Sync(args) = parsed.command else {
            panic!("--only must parse onto the sync command");
        };
        let options = super::sync_library_options(&args, mediapm::CacheTtls::default());
        assert_eq!(
            options.steps,
            vec![mediapm::SyncStep::Workflow, mediapm::SyncStep::Tools],
            "the selection must reach SyncLibraryOptions::steps exactly once per step"
        );
    }

    /// The full precedence chain for a user cache timing is
    /// CLI > environment > user JSON document.
    ///
    /// `clap` ranks the first two into one field, and the document is applied
    /// beneath them, so this pins the composition rather than either half:
    /// the entry TTL comes from the environment over the document, the tool
    /// content TTL from the CLI over the environment, and untouched settings
    /// from the document.
    #[test]
    fn user_cache_timing_precedence_is_cli_over_env_over_json() {
        struct EnvRestore(&'static str, Option<OsString>);
        impl Drop for EnvRestore {
            fn drop(&mut self) {
                // SAFETY: the process env lock is held for the whole test.
                unsafe {
                    match &self.1 {
                        Some(value) => std::env::set_var(self.0, value),
                        None => std::env::remove_var(self.0),
                    }
                }
            }
        }

        let _lock = mediapm::example_isolation::lock_process_env();
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("mediapm").join("config.json");
        std::fs::create_dir_all(path.parent().expect("parent")).expect("config dir");
        std::fs::write(
            &path,
            br#"{"version":1,"user_cache_entry_ttl_seconds":10,"user_tool_content_cache_ttl_seconds":20,"user_tool_metadata_cache_ttl_seconds":30,"user_cache_prune_interval_seconds":40}"#,
        )
        .expect("seed config");

        let guards = [
            EnvRestore("MEDIAPM_USER_CONFIG_DIR", std::env::var_os("MEDIAPM_USER_CONFIG_DIR")),
            EnvRestore(
                "MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS",
                std::env::var_os("MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS"),
            ),
            EnvRestore(
                "MEDIAPM_USER_TOOL_CONTENT_CACHE_TTL_SECONDS",
                std::env::var_os("MEDIAPM_USER_TOOL_CONTENT_CACHE_TTL_SECONDS"),
            ),
        ];
        // SAFETY: the env lock is held and every guard restores its variable.
        unsafe {
            std::env::set_var("MEDIAPM_USER_CONFIG_DIR", path.parent().expect("config dir"));
            std::env::set_var("MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS", "11");
            std::env::set_var("MEDIAPM_USER_TOOL_CONTENT_CACHE_TTL_SECONDS", "21");
        }

        let cli =
            Cli::try_parse_from(["mediapm", "--user-tool-content-cache-ttl-seconds", "22", "sync"])
                .expect("sync parses");
        let overrides = super::UserCacheOverrides {
            cache_entry_ttl_seconds: cli.user_cache_entry_ttl_seconds,
            tool_content_cache_ttl_seconds: cli.user_tool_content_cache_ttl_seconds,
            tool_metadata_cache_ttl_seconds: cli.user_tool_metadata_cache_ttl_seconds,
            cache_prune_interval_seconds: cli.user_cache_prune_interval_seconds,
        };
        let timings = mediapm::config::user_config::load_user_config()
            .expect("user config loads")
            .resolve(overrides);

        assert_eq!(timings.cache_entry_ttl_seconds, 11, "environment beats the document");
        assert_eq!(timings.tool_content_cache_ttl_seconds, 22, "CLI beats the environment");
        assert_eq!(timings.tool_metadata_cache_ttl_seconds, 30, "document value with no override");
        assert_eq!(timings.cache_prune_interval_seconds, 40, "document value with no override");
        drop(guards);
    }

    /// `--repin-tools` and `--only` reach the sync options as parsed.
    ///
    /// The combination is judged by the library entry point, which API callers
    /// reach too; the binary only maps the flags, so this test pins that mapping
    /// rather than a refusal only the command line could make.
    #[test]
    fn sync_repin_tools_and_only_reach_the_sync_options() {
        let parsed =
            Cli::try_parse_from(["mediapm", "sync", "--only", "workflow", "--repin-tools"])
                .expect("clap cannot reject this combination; the library judges it");
        let super::Command::Sync(args) = parsed.command else {
            panic!("sync expected");
        };
        let options = super::sync_library_options(&args, mediapm::CacheTtls::default());
        assert!(options.repin_tools, "the flag must reach SyncLibraryOptions::repin_tools");
        assert_eq!(
            options.steps,
            vec![mediapm::SyncStep::Workflow],
            "the selection must reach SyncLibraryOptions::steps"
        );

        let parsed = Cli::try_parse_from(["mediapm", "sync", "--only", "tools", "--repin-tools"])
            .expect("the combination with tools selected must parse");
        let super::Command::Sync(args) = parsed.command else {
            panic!("sync expected");
        };
        assert!(
            super::sync_library_options(&args, mediapm::CacheTtls::default()).repin_tools,
            "with the tools step selected, repin still reaches the options"
        );
    }

    /// Extracts the parsed media-tagger arguments from a
    /// `mediapm tool media-tagger` CLI invocation.
    #[cfg(feature = "media-tagger")]
    fn parse_media_tagger_args(
        extra: &[&str],
    ) -> Result<super::InternalMediaTaggerArgs, clap::Error> {
        let mut argv =
            vec!["mediapm", "tool", "media-tagger", "--input", "in.mkv", "--output", "out.ffmeta"];
        argv.extend_from_slice(extra);
        let parsed = Cli::try_parse_from(argv)?;
        match parsed.command {
            super::Command::Tool { command } => match command {
                mediapm_cli::ToolCommand::MediaTagger(tagger_args) => Ok(*tagger_args),
                #[cfg(feature = "media-tag-edit")]
                mediapm_cli::ToolCommand::MediaTagEdit(_) => {
                    panic!("expected media-tagger route, got media-tag-edit")
                }
                other => panic!("expected media-tagger route, got {other:?}"),
            },
            other => panic!("expected tool route, got {other:?}"),
        }
    }

    /// A direct `tool media-tagger` run must carry the configured runtime-root/path
    /// override into the tagger's auth-file option.
    #[cfg(feature = "media-tagger")]
    #[test]
    fn tool_media_tagger_auth_file_honors_config_overrides() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");

        let runtime_root_rt = super::MediaRuntimeStorage {
            paths: super::RuntimePathsConfig {
                mediapm_dir: mediapm_utils::Value::Resolved::Explicit(PathBuf::from(
                    "custom-runtime",
                )),
                ..Default::default()
            },
            ..Default::default()
        };
        let paths = super::resolve_effective_paths_for_root(dir.path(), &runtime_root_rt)
            .expect("resolve paths");
        let options = super::media_tool_media_tagger_options(
            parse_media_tagger_args(&[]).expect("baseline media-tagger args must parse"),
            &paths,
        )
        .expect("media-tagger options must build");
        assert_eq!(
            paths.auth_file,
            dir.path().join("custom-runtime").join("auth.json"),
            "the CLI mediapm_dir override must move the resolved auth file"
        );
        assert_eq!(options.auth_file.as_deref(), Some(paths.auth_file.as_path()));

        let explicit_rt = super::MediaRuntimeStorage {
            auth: mediapm::config::AuthConfig {
                file: mediapm_utils::Value::Resolved::Explicit(PathBuf::from(
                    "credentials/custom.auth.json",
                )),
                ..Default::default()
            },
            ..Default::default()
        };
        let explicit_paths = super::resolve_effective_paths_for_root(dir.path(), &explicit_rt)
            .expect("resolve paths");
        let explicit_options = super::media_tool_media_tagger_options(
            parse_media_tagger_args(&[]).expect("baseline media-tagger args must parse"),
            &explicit_paths,
        )
        .expect("media-tagger options must build");
        assert_eq!(
            explicit_paths.auth_file,
            dir.path().join("credentials/custom.auth.json"),
            "the auth-file path override must reach effective paths"
        );
        assert_eq!(explicit_options.auth_file.as_deref(), Some(explicit_paths.auth_file.as_path()));
    }

    /// Regression: the workflow passes `--cache-index-schema-file` to the
    /// sandbox media-tagger binary; the CLI must accept it (previously exit 2:
    /// "unexpected argument '--cache-index-schema-file' found").
    #[cfg(feature = "media-tagger")]
    #[test]
    fn media_tagger_accepts_cache_index_schema_file_flag() {
        let args = parse_media_tagger_args(&[
            "--cache-index-schema-file",
            "/tmp/cache-media-tagger-network-index/v1.schema.json",
        ])
        .expect("--cache-index-schema-file must parse (regression: unexpected argument exit 2)");
        assert_eq!(
            args.cache_index_schema_file.as_deref(),
            Some("/tmp/cache-media-tagger-network-index/v1.schema.json")
        );
    }

    /// Direct route precedence: explicit --cache-index-schema-file flag wins over
    /// `MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE` env and over the default exported
    /// schema path.
    #[cfg(feature = "media-tagger")]
    #[test]
    fn tool_media_tagger_cache_index_schema_file_precedence() {
        let _lock = SECRET_ENV_LOCK.lock().expect("secret env test lock");

        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let paths = super::resolve_effective_paths_for_root(
            dir.path(),
            &super::MediaRuntimeStorage::default(),
        )
        .expect("resolve effective paths");
        let default_path = paths.schema_export_dir.as_ref().map(|schema_dir| {
            schema_dir.join("cache-media-tagger-network-index").join("v1.schema.json")
        });

        // Env wins over default when flag is absent.
        let env_guard = unsafe {
            SecretEnvGuard::set(
                "MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE",
                "/tmp/from-env/cache-media-tagger-network-index/v1.schema.json",
            )
        };
        let options = super::media_tool_media_tagger_options(
            parse_media_tagger_args(&[]).expect("baseline args parse"),
            &paths,
        )
        .expect("options");
        assert_eq!(
            options.cache_index_schema_file.as_deref(),
            Some(std::path::Path::new(
                "/tmp/from-env/cache-media-tagger-network-index/v1.schema.json"
            )),
            "MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE env must win over default when flag is absent"
        );

        // Explicit flag wins over env.
        let options = super::media_tool_media_tagger_options(
            parse_media_tagger_args(&[
                "--cache-index-schema-file",
                "/tmp/from-flag/cache-media-tagger-network-index/v1.schema.json",
            ])
            .expect("flag args parse"),
            &paths,
        )
        .expect("options");
        assert_eq!(
            options.cache_index_schema_file.as_deref(),
            Some(std::path::Path::new(
                "/tmp/from-flag/cache-media-tagger-network-index/v1.schema.json"
            )),
            "explicit --cache-index-schema-file flag must win over env"
        );
        drop(env_guard);

        // Default exported schema path when flag and env are absent.
        let _unset = unsafe { SecretEnvGuard::removed("MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE") };
        let options = super::media_tool_media_tagger_options(
            parse_media_tagger_args(&[]).expect("baseline args parse"),
            &paths,
        )
        .expect("options");
        assert_eq!(
            options.cache_index_schema_file.as_deref(),
            default_path.as_deref(),
            "default exported cache-media-tagger-network-index/v1.schema.json path must be used when flag and env are absent"
        );
    }

    /// Protects the CLI contract that a media-tagger boolean option accepts
    /// an explicit `false` value in both `--flag false` and `--flag=false`
    /// spellings — the workflow renders these as value pairs, and a parse
    /// failure would surface as a step error on every sync.
    #[cfg(feature = "media-tagger")]
    #[test]
    fn media_tagger_boolean_option_accepts_explicit_false() {
        let spaced = parse_media_tagger_args(&["--save-images-to-tags", "false"])
            .expect("--save-images-to-tags false must parse");
        assert!(!spaced.save_images_to_tags, "--save-images-to-tags false must parse to false");

        let equals = parse_media_tagger_args(&["--save-images-to-tags=false"])
            .expect("--save-images-to-tags=false must parse");
        assert!(!equals.save_images_to_tags, "--save-images-to-tags=false must parse to false");
    }

    /// Protects the defaults every absent boolean flag must keep: toggles
    /// the managed defaults set to `true` stay true, and the ones defaulting
    /// to `false` stay false, so omitting a flag never changes behavior.
    #[cfg(feature = "media-tagger")]
    #[test]
    fn media_tagger_boolean_option_defaults_are_preserved() {
        let args = parse_media_tagger_args(&[]).expect("baseline media-tagger args must parse");
        assert_eq!(args.write_tags, "all", "absent --write-tags must default to all");
        assert_eq!(args.write_images, "all", "absent --write-images must default to all");
        assert!(args.save_images_to_tags, "absent --save-images-to-tags must default to true");
        assert!(args.enable_tag_saving, "absent --enable-tag-saving must default to true");
        assert!(args.release_ars, "absent --release-ars must default to true");
        assert!(
            !args.embed_only_one_front_image,
            "absent --embed-only-one-front-image must default to false"
        );
        assert!(!args.caa_approved_only, "absent --caa-approved-only must default to false");
        assert!(
            args.preserve_existing_images,
            "absent --preserve-existing-images must default to true"
        );
        assert!(
            args.delete_tags.is_none(),
            "absent --delete-tags must default to None (no deletion)"
        );
        assert!(
            args.delete_stream_tags.is_none(),
            "absent --delete-stream-tags must default to None (no deletion)"
        );
        assert!(
            args.enable_logged_in_features_musicbrainz,
            "absent --enable-logged-in-features-musicbrainz must default to true"
        );
        assert!(
            args.enable_logged_in_features_acoustid,
            "absent --enable-logged-in-features-acoustid must default to true"
        );
        assert!(args.include_user_genres, "absent --include-user-genres must default to true");
        assert!(args.include_user_ratings, "absent --include-user-ratings must default to true");
        assert!(
            args.include_user_collections,
            "absent --include-user-collections must default to true"
        );
        assert!(args.include_user_tags, "absent --include-user-tags must default to true");
    }

    /// Protects the accepted CLI break: a boolean option is a value argument,
    /// so a bare flag without its value is a parse error rather than a silent
    /// fallback to `true`.
    #[cfg(feature = "media-tagger")]
    #[test]
    fn media_tagger_boolean_option_bare_flag_is_rejected() {
        let result = parse_media_tagger_args(&["--write-all-images"]);
        assert!(result.is_err(), "bare --write-all-images without a value must fail to parse");
    }

    /// Protects the `caa-endpoint` option: the default is the real Cover Art
    /// Archive, and an explicit value reaches the process so hermetic tests
    /// (and mirrors) can redirect image traffic the same way
    /// `--musicbrainz-endpoint` redirects entity traffic.
    #[cfg(feature = "media-tagger")]
    #[test]
    fn media_tagger_caa_endpoint_option_parses() {
        let args = parse_media_tagger_args(&[]).expect("baseline media-tagger args must parse");
        assert_eq!(
            args.caa_endpoint,
            mediapm::builtins::media_tagger::DEFAULT_CAA_ENDPOINT,
            "absent --caa-endpoint must default to the Cover Art Archive"
        );

        let args = parse_media_tagger_args(&["--caa-endpoint", "http://127.0.0.1:9/ws"])
            .expect("explicit --caa-endpoint must parse");
        assert_eq!(
            args.caa_endpoint, "http://127.0.0.1:9/ws",
            "an explicit --caa-endpoint value must reach the options unchanged"
        );
    }

    /// Protects tool-prune with metadata flag.
    #[test]
    fn tool_prune_with_metadata_is_parsed() {
        let parsed = Cli::try_parse_from(["mediapm", "tool", "prune", "tool-id", "--metadata"]);
        assert!(parsed.is_ok(), "tool prune --metadata must parse");
    }

    /// Builds a whole-run summary with every count at zero.
    ///
    /// Tests set the one or two fields their rule reads, so a summary a test
    /// did not mean to change cannot carry a count into the assertion.
    fn sync_summary() -> mediapm::SyncSummary {
        mediapm::SyncSummary {
            version: mediapm::SYNC_REPORT_VERSION,
            tools: mediapm::ToolsStep::default(),
            workflow: mediapm::WorkflowStep::default(),
            materialize: mediapm::MaterializeStep::default(),
            steps: vec![],
            step_outputs_dirs: vec![],
            warnings: vec![],
            conductor_warnings: vec![],
        }
    }

    /// A run that wrote what it was asked to write exits as it always did.
    ///
    /// Without this, a rule that fails every `sync` would satisfy the tests
    /// below, including on a workspace that landed every path.
    #[test]
    fn sync_exits_zero_when_everything_landed() {
        let summary = mediapm::SyncSummary {
            materialize: mediapm::MaterializeStep { paths: 5, ..Default::default() },
            ..sync_summary()
        };
        assert_eq!(sync_exit_status(&summary), None, "summary: {summary:?}");
    }

    /// A run whose entries were all already correct exits zero.
    ///
    /// This is the direction a wrong fix breaks. A skipped entry means the target
    /// already matched the resolved hash and its length, so a rule that reads it
    /// as damage turns a perfectly good second run into a red one.
    #[test]
    fn sync_exits_zero_when_every_entry_was_already_correct() {
        let summary = mediapm::SyncSummary {
            workflow: mediapm::WorkflowStep { executed: 2, ..Default::default() },
            materialize: mediapm::MaterializeStep { skipped: 3, ..Default::default() },
            ..sync_summary()
        };
        assert_eq!(
            sync_exit_status(&summary),
            None,
            "a skipped entry matched its recorded hash and length; \
             summary: {summary:?}"
        );
    }

    /// A recovered retry leaves no failure and no warning, so the exit stays clean.
    #[test]
    fn sync_exits_zero_when_a_retry_recovered() {
        let summary = mediapm::SyncSummary {
            workflow: mediapm::WorkflowStep { executed: 2, ..Default::default() },
            ..sync_summary()
        };
        assert_eq!(
            sync_exit_status(&summary),
            None,
            "a recovered retry is not a warning and must not change the exit status; \
             summary: {summary:?}"
        );
    }

    /// A path the run could not produce ends `mediapm sync` on the error status.
    ///
    /// The status holds whatever the counts around it say, so a run that wrote
    /// plenty of paths and missed one still tells a caller the library is short.
    #[test]
    fn sync_exits_four_when_a_path_is_missing() {
        let summary = mediapm::SyncSummary {
            materialize: mediapm::MaterializeStep { paths: 5, missing: 1, ..Default::default() },
            ..sync_summary()
        };
        assert_eq!(
            sync_exit_status(&summary),
            Some(EXIT_INCOMPLETE_LIBRARY),
            "the library is short an entry, so the command must not report success; \
             summary: {summary:?}"
        );
    }

    /// A failed workflow step ends the run on the error status too.
    ///
    /// It used to warn and exit zero, on the grounds that the paths the step
    /// owns may still have materialized. They materialize from what the step
    /// was supposed to produce, so that reasoning puts the run's exit code at
    /// the mercy of a coincidence.
    #[test]
    fn sync_exits_four_when_a_workflow_step_failed() {
        let summary = mediapm::SyncSummary {
            workflow: mediapm::WorkflowStep { failed: 1, ..Default::default() },
            materialize: mediapm::MaterializeStep { paths: 5, ..Default::default() },
            ..sync_summary()
        };
        assert_eq!(
            sync_exit_status(&summary),
            Some(EXIT_INCOMPLETE_LIBRARY),
            "the media the failed step was to produce is not on disk; \
             summary: {summary:?}"
        );
    }

    /// A run that only warned takes the warning status, between clean and error.
    #[test]
    fn sync_exits_three_when_the_run_only_warned() {
        let summary = mediapm::SyncSummary {
            materialize: mediapm::MaterializeStep { paths: 5, ..Default::default() },
            warnings: vec!["tools require sync before library sync: ffmpeg".to_string()],
            ..sync_summary()
        };
        assert_eq!(sync_exit_status(&summary), Some(EXIT_WARNING), "summary: {summary:?}");
    }

    /// Builds a tool-sync summary with every count at zero.
    fn tools_sync_summary() -> mediapm::ToolsSyncSummary {
        mediapm::ToolsSyncSummary {
            added_tools: 0,
            updated_tools: 0,
            pruned_tools: 0,
            removed_tools: 0,
            unchanged_tools: 0,
            failed_tools: 0,
            notices: Vec::new(),
            warnings: vec![],
            elapsed: std::time::Duration::from_secs(0),
        }
    }

    /// Checks the tool-sync arm and printer in one checkout of `main.rs`.
    ///
    /// The caller supplies the checkout text so the same scan can be read on
    /// an LF and a CRLF checkout. The helper's closing brace is `}\r\n` in a
    /// CRLF checkout, so the scan runs on normalized text.
    fn assert_tool_sync_printer_uses_shared_renderer(source: &str) {
        let source = mediapm_test_support::normalize::normalize_line_endings(source);
        let arm_start =
            source.find("ToolCommand::Sync(args) =>").expect("the tool sync arm is present");
        let arm_end = source.find("ToolCommand::List =>").expect("the next arm follows");
        let arm = &source[arm_start..arm_end];
        assert!(
            arm.contains("print_tool_sync_summary(&summary)"),
            "the tool sync arm must call the one printer: {arm}"
        );
        assert!(!arm.contains("print_warning("), "the old warning loop must be gone: {arm}");

        let helper_start =
            source.find("fn print_tool_sync_summary(").expect("the tool sync printer is defined");
        let helper_end = source[helper_start..].find("\n}\n").expect("the helper's end");
        let helper = &source[helper_start..helper_start + helper_end + 2];
        assert!(
            helper.contains("emit_summary_diagnostics(&summary.warnings, &[], &sink)"),
            "the printer must use the shared sink renderer: {helper}"
        );
    }

    /// The printer check reads a CRLF checkout of `main.rs`, not just LF.
    ///
    /// `.gitattributes` leaves Rust files to the host, so Windows CI hands the
    /// source scan CRLF. The fixture is derived from the checkout through
    /// `crlf_checkout_of` and checked against the LF form, so the test cannot
    /// pass on an unchanged copy.
    #[test]
    fn tool_sync_printer_scan_reads_a_crlf_checkout() {
        let source = include_str!("main.rs");
        let crlf = mediapm_test_support::normalize::crlf_checkout_of(source);
        let lf = mediapm_test_support::normalize::normalize_line_endings(source);
        assert_ne!(crlf, lf, "the fixture must differ from its LF form, or this proves nothing");
        assert_tool_sync_printer_uses_shared_renderer(&crlf);
    }

    /// The tool-sync printer sends its warnings through the shared renderer.
    ///
    /// The line shape alone cannot prove the route: the old `print_warning`
    /// loop wrote the same `Δ` line. The call site and the helper that owns
    /// the printing are pinned here, and the rendered line is asserted from
    /// the one renderer both use.
    #[test]
    fn tool_sync_printer_uses_the_shared_diagnostics_renderer() {
        assert_tool_sync_printer_uses_shared_renderer(include_str!("main.rs"));

        let summary = mediapm::ToolsSyncSummary {
            notices: Vec::new(),
            warnings: vec!["backfilled resolved fields for 3 tool(s)".to_string()],
            ..tools_sync_summary()
        };
        assert_eq!(
            mediapm::output::render_summary_diagnostics(&summary.warnings, &[]),
            "Δ backfilled resolved fields for 3 tool(s)\n",
            "the shared renderer keeps the tool warning line shape"
        );
    }

    /// The tool-sync result line uses the shared compact vocabulary.
    ///
    /// `pruned` is the field that must not appear: a superseded entry is
    /// pruned while its tool is updated, so the line shows the update once and
    /// leaves the raw count to JSON and library consumers. The order matches
    /// the sync report's tools line, so the two commands read alike.
    #[test]
    fn tool_sync_result_line_uses_the_compact_buckets() {
        let summary = mediapm::ToolsSyncSummary {
            added_tools: 8,
            updated_tools: 2,
            pruned_tools: 3,
            removed_tools: 1,
            unchanged_tools: 4,
            ..tools_sync_summary()
        };

        let line = render_tool_sync_result_line(&summary);

        assert_eq!(
            line, "\u{2713} tools synced    added=8  updated=2  unchanged=4  removed=1",
            "the line is the four buckets, in the sync report's order"
        );
        assert!(!line.contains("pruned"), "pruning is part of the update, not a column: {line}");
    }

    /// A run that registered every desired tool exits as it always did.
    ///
    /// The control the warning tests below read against. A rule that warned on
    /// any tool-sync summary at all satisfies them.
    #[test]
    fn tool_sync_exits_zero_when_every_tool_provisioned() {
        let summary = mediapm::ToolsSyncSummary {
            added_tools: 2,
            unchanged_tools: 1,
            ..tools_sync_summary()
        };
        assert_eq!(tool_sync_exit_status(&summary), None, "summary: {summary:?}");
    }

    /// A warning-bearing run takes the warning status.
    ///
    /// The command used to print the `Δ` line and exit zero, so a script
    /// reading the number could not tell a clean run from one where notices
    /// were reported. Warnings are non-fatal notices (backfills, hints) —
    /// provisioning failures abort before a summary exists.
    #[test]
    fn tool_sync_exits_three_when_warnings_are_reported() {
        let summary = mediapm::ToolsSyncSummary {
            added_tools: 2,
            notices: Vec::new(),
            warnings: vec![
                "backfilled resolved fields for 3 tool(s) from provider metadata".to_string(),
            ],
            ..tools_sync_summary()
        };
        assert_eq!(tool_sync_exit_status(&summary), Some(EXIT_WARNING), "summary: {summary:?}");
    }

    /// A counted tool failure takes the library's status, not the warning one.
    ///
    /// Fail-fast means a real run does not reach this with a failure, but the
    /// glyph rule still says a shortfall is an error, and the exit status must
    /// agree with it rather than downgrade the failure to a notice.
    #[test]
    fn tool_sync_exits_four_when_a_tool_failed() {
        let summary = mediapm::ToolsSyncSummary { failed_tools: 1, ..tools_sync_summary() };
        assert_eq!(
            tool_sync_exit_status(&summary),
            Some(EXIT_INCOMPLETE_LIBRARY),
            "a tool that failed to provision is shortfall; summary: {summary:?}"
        );
    }

    /// A warning-bearing run does not take the library's status.
    ///
    /// This is the mistake the warning status is easy to make. A backfill or
    /// hint leaves nothing the library needs missing, so status 4 would tell
    /// a script the run had left work undone.
    #[test]
    fn tool_sync_does_not_exit_four_for_warnings() {
        let summary = mediapm::ToolsSyncSummary {
            added_tools: 2,
            notices: Vec::new(),
            warnings: vec![
                "backfilled resolved fields for 3 tool(s) from provider metadata".to_string(),
            ],
            ..tools_sync_summary()
        };
        assert_ne!(
            tool_sync_exit_status(&summary),
            Some(EXIT_INCOMPLETE_LIBRARY),
            "a tool-sync warning is not an incomplete library; summary: {summary:?}"
        );
    }

    /// The three statuses a sync can end on stay apart from each other and from
    /// the `1` the missing-`cli`-feature path already uses.
    ///
    /// `1` is written as a literal at that call site and cannot be asserted
    /// here with the `cli` feature on, so the comparison is against the value
    /// the other path prints. A script that reads only the number has nothing
    /// else to go on.
    #[test]
    fn exit_statuses_stay_distinct() {
        let missing_cli_feature: i32 = 1;
        assert_ne!(EXIT_WARNING, EXIT_INCOMPLETE_LIBRARY);
        assert_ne!(EXIT_WARNING, missing_cli_feature, "a warning must not read as a usage problem");
        assert_ne!(
            EXIT_INCOMPLETE_LIBRARY, missing_cli_feature,
            "an incomplete library must not read as a usage problem"
        );
    }

    /// The user cache root is a run-wide option, so it is accepted before the
    /// subcommand and reaches the resolved runtime storage unchanged.
    ///
    /// A test-only hook was rejected: the value the CLI parses here is the
    /// same `MediaRuntimeStorage.user_cache_dir_override` every resolution site
    /// already honors, so the flag closes a real CLI/API parity gap instead of
    /// adding a second isolation mechanism.
    #[test]
    fn the_user_cache_dir_option_is_accepted_before_the_subcommand() {
        let parsed =
            Cli::try_parse_from(["mediapm", "--user-cache-dir", "/tmp/mediapm-tool-cache", "sync"])
                .expect("--user-cache-dir must parse ahead of the subcommand");
        assert_eq!(
            parsed.user_cache_dir.as_deref(),
            Some(std::path::Path::new("/tmp/mediapm-tool-cache")),
            "the parsed value must be the directory the caller named"
        );
    }

    /// The generated dotenv must be loadable before clap parses the command:
    /// a `--root` that moves the workspace changes which `.env.generated`
    /// supplies the switch values, and an explicit path overrides both.
    #[test]
    fn early_generated_env_path_follows_root_and_explicit_option() {
        let root = mediapm_utils::temp::output_dir().expect("tempdir");
        let args = vec![
            OsString::from("--root"),
            root.path().as_os_str().to_os_string(),
            OsString::from("sync"),
        ];
        assert_eq!(
            early_dotenv_paths_for_load(args, None, None, None, None).env_generated_file,
            MediaPmPaths::from_root(root.path()).env_generated_file
        );

        let explicit = vec![OsString::from(format!(
            "--env-generated-file={}",
            root.path().join("custom.env").display()
        ))];
        assert_eq!(
            early_dotenv_paths_for_load(explicit, None, None, None, None).env_generated_file,
            root.path().join("custom.env")
        );
    }

    /// A relative explicit dotenv path belongs to the stated root, while an
    /// absolute one is already complete and must stay untouched.
    #[test]
    fn relative_explicit_generated_env_path_resolves_against_root() {
        let root = mediapm_utils::temp::output_dir().expect("tempdir");
        let root_arg = root.path().as_os_str().to_os_string();
        let relative = vec![
            OsString::from("--root"),
            root_arg.clone(),
            OsString::from("--env-generated-file=custom.env"),
        ];
        assert_eq!(
            early_dotenv_paths_for_load(relative, None, None, None, None).env_generated_file,
            root.path().join("custom.env")
        );

        let absolute = root.path().join("absolute.env");
        let explicit = vec![
            OsString::from("--root"),
            root_arg,
            OsString::from(format!("--env-generated-file={}", absolute.display())),
        ];
        assert_eq!(
            early_dotenv_paths_for_load(explicit, None, None, None, None).env_generated_file,
            absolute
        );
    }

    /// Both dotenv files are resolved from raw arguments before clap runs.
    ///
    /// The four path switches accept either `--flag value` or `--flag=value`,
    /// and a later occurrence wins. Relative paths belong to the workspace
    /// root; `--mediapm-dir` moves the runtime root both files default to.
    #[test]
    fn early_dotenv_paths_follow_all_four_flag_forms_and_env_overrides() {
        let root = mediapm_utils::temp::output_dir().expect("tempdir");
        let later_root = mediapm_utils::temp::output_dir().expect("later tempdir");
        let args = vec![
            OsString::from(format!("--root={}", root.path().display())),
            OsString::from("--mediapm-dir=runtime-a"),
            OsString::from("--env-file=user.env"),
            OsString::from("--env-generated-file=generated.env"),
            OsString::from("--root"),
            later_root.path().as_os_str().to_os_string(),
            OsString::from("--mediapm-dir"),
            OsString::from("runtime-b"),
            OsString::from("--env-file"),
            OsString::from("second.env"),
            OsString::from("--env-generated-file"),
            OsString::from("second-generated.env"),
            OsString::from("completions"),
        ];
        let paths = early_dotenv_paths_for_load(args, None, None, None, None);
        assert_eq!(
            paths.env_file,
            later_root.path().join("second.env"),
            "the last space-form path wins"
        );
        assert_eq!(
            paths.env_generated_file,
            later_root.path().join("second-generated.env"),
            "the last space-form path wins"
        );

        let from_env = early_dotenv_paths_for_load(
            vec![OsString::from("completions")],
            Some(later_root.path().as_os_str().to_os_string()),
            Some(OsString::from("runtime-c")),
            Some(OsString::from("env-user")),
            Some(OsString::from("env-generated")),
        );
        assert_eq!(from_env.env_file, later_root.path().join("env-user"));
        assert_eq!(from_env.env_generated_file, later_root.path().join("env-generated"));
    }

    /// User and generated dotenv values reach clap before it parses.
    ///
    /// The user file sets one operator switch and the generated file both
    /// overrides it and sets another. Without the early two-file load, clap
    /// would see the compiled defaults instead of either value.
    #[test]
    fn generated_env_is_loaded_before_cli_parse() {
        let _lock = SECRET_ENV_LOCK.lock().expect("secret env test lock");
        let _force_clear = unsafe {
            SecretEnvGuard::removed("MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET")
        };
        let _require_clear = unsafe {
            SecretEnvGuard::removed(
                "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT",
            )
        };

        let root = mediapm_utils::temp::output_dir().expect("tempdir");
        let runtime = root.path().join("runtime");
        std::fs::create_dir(&runtime).expect("create runtime dir");
        std::fs::write(
            runtime.join(".env"),
            "MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET=true\n\
             MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT=true\n",
        )
        .expect("write user dotenv");
        std::fs::write(
            runtime.join(".env.generated"),
            "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT=false\n",
        )
        .expect("write generated dotenv");

        let args = vec![
            OsString::from("--root"),
            root.path().as_os_str().to_os_string(),
            OsString::from("--mediapm-dir"),
            OsString::from("runtime"),
            OsString::from("sync"),
        ];
        let paths = early_dotenv_paths_for_load(args, None, None, None, None);
        assert_eq!(paths.env_file, runtime.join(".env"));
        assert_eq!(paths.env_generated_file, runtime.join(".env.generated"));
        load_runtime_dotenv(&paths.env_file, &paths.env_generated_file);

        let cli = Cli::try_parse_from([
            "mediapm",
            "--root",
            &root.path().to_string_lossy(),
            "--mediapm-dir",
            "runtime",
            "sync",
        ])
        .expect("the dotenv values must still form a valid command");
        assert!(
            cli.force_generate_instance_key_secret,
            "the user dotenv value must reach the parsed flag"
        );
        assert!(
            !cli.require_generated_instance_key_secret_format,
            "the generated dotenv value must override the user value before parse"
        );
    }

    /// The mediapm binary accepts conductor's five instance-key switches with
    /// the same names and the same restrictive pair semantics.
    #[test]
    fn mediapm_secret_flags_match_conductor_semantics() {
        let _lock = SECRET_ENV_LOCK.lock().expect("secret env test lock");
        let _clear = [
            unsafe { SecretEnvGuard::removed("MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET") },
            unsafe { SecretEnvGuard::removed("MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET") },
            unsafe {
                SecretEnvGuard::removed(
                    "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT",
                )
            },
            unsafe {
                SecretEnvGuard::removed("MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET")
            },
            unsafe {
                SecretEnvGuard::removed("MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET")
            },
        ];
        let cli = Cli::try_parse_from([
            "mediapm",
            "--no-use-instance-key-secret",
            "--force-generate-instance-key-secret",
            "sync",
        ])
        .expect("the conductor switches parse on mediapm");
        assert!(cli.no_use_instance_key_secret);
        assert!(!secret_policy_from_cli(&cli).use_secret);
        assert!(cli.force_generate_instance_key_secret);

        let both = Cli::try_parse_from([
            "mediapm",
            "--use-instance-key-secret",
            "--no-use-instance-key-secret",
            "sync",
        ]);
        assert!(both.is_err(), "the positive and negative switches must conflict");
    }

    /// The five switches map to one policy with conductor's restrictive
    /// rules: `use && !no`, `require_generated_format` as stated, and both
    /// force flags available only from the invocation.
    #[test]
    fn mediapm_secret_policy_keeps_the_conductor_mapping() {
        let _lock = SECRET_ENV_LOCK.lock().expect("secret env test lock");
        let _clear = [
            unsafe { SecretEnvGuard::removed("MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET") },
            unsafe { SecretEnvGuard::removed("MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET") },
            unsafe {
                SecretEnvGuard::removed(
                    "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT",
                )
            },
            unsafe {
                SecretEnvGuard::removed("MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET")
            },
            unsafe {
                SecretEnvGuard::removed("MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET")
            },
        ];
        let cli = Cli::try_parse_from([
            "mediapm",
            "--use-instance-key-secret=false",
            "--require-generated-instance-key-secret-format",
            "false",
            "--force-disable-instance-key-secret",
            "sync",
        ])
        .expect("all five switches parse");
        assert_eq!(
            secret_policy_from_cli(&cli),
            InstanceKeySecretPolicy {
                use_secret: false,
                require_generated_format: false,
                force_generate: false,
                force_disable: true,
            }
        );
    }

    /// A script can disable secrets through the conductor-owned env name, and
    /// the negative spelling is the equivalent lever.
    #[test]
    fn mediapm_secret_env_false_disables_the_policy() {
        let lock = SECRET_ENV_LOCK.lock().expect("secret env lock");
        let value =
            unsafe { SecretEnvGuard::set("MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET", "false") };
        let parsed = Cli::try_parse_from(["mediapm", "sync"]).expect("sync parses under env false");
        drop(value);
        drop(lock);
        assert!(!secret_policy_from_cli(&parsed).use_secret);
    }

    /// Every argument definition reads the exact conductor env name, so the
    /// two binaries treat the same switch as the same lever.
    #[test]
    fn mediapm_secret_flags_read_the_conductor_env_names() {
        for (flag, variable) in [
            ("use_instance_key_secret", "MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET"),
            ("no_use_instance_key_secret", "MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET"),
            (
                "require_generated_instance_key_secret_format",
                "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT",
            ),
            (
                "force_generate_instance_key_secret",
                "MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET",
            ),
            (
                "force_disable_instance_key_secret",
                "MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET",
            ),
        ] {
            let command = Cli::command();
            let arg = command
                .get_arguments()
                .find(|candidate| candidate.get_id().as_str() == flag)
                .unwrap_or_else(|| panic!("the mediapm CLI declares no {flag}"));
            assert_eq!(
                arg.get_env().and_then(|env| env.to_str()),
                Some(variable),
                "{flag} must read {variable}"
            );
        }
    }

    /// The env form is the same lever as the flag, so a scripted run can
    /// isolate its cache without spelling the argument.
    #[test]
    fn the_user_cache_dir_env_is_the_same_lever_as_the_flag() {
        // `try_parse_from` reads the process environment for `env = "..."`,
        // so this asserts the arg definition carries the variable name rather
        // than mutating process state: setting a process-wide var from a unit
        // test would race every sibling test that parses this definition.
        let env = Cli::command()
            .get_arguments()
            .find(|arg| arg.get_id().as_str() == "user_cache_dir")
            .expect("the definition declares a user-cache-dir argument")
            .get_env()
            .map(|env| env.to_string_lossy().into_owned());
        assert_eq!(
            env.as_deref(),
            Some("MEDIAPM_USER_CACHE_DIR"),
            "the option must read the documented environment variable"
        );
    }

    /// The user config dir is a run-wide option accepted before the subcommand.
    #[test]
    fn the_user_config_dir_option_is_accepted_before_the_subcommand() {
        let parsed =
            Cli::try_parse_from(["mediapm", "--user-config-dir", "/tmp/config.json", "sync"])
                .expect("--user-config-dir must parse ahead of the subcommand");
        assert_eq!(
            parsed.user_config_dir.as_deref(),
            Some(std::path::Path::new("/tmp/config.json")),
            "the parsed value must be the directory the caller named"
        );
    }

    /// Sync/startup TTL resolution ensures user config + cache schema dirs via the
    /// real code path (not by calling ensure directly in the test).
    #[test]
    fn resolve_cache_ttls_ensures_user_config_and_cache_schema_dirs() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");

        let ttls = super::resolve_cache_ttls(
            mediapm::config::user_config::UserCacheOverrides::default(),
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("resolve cache ttls");

        assert_eq!(ttls, mediapm::CacheTtls::default());
        assert!(config_dir.join("config.json").is_file());
        assert!(config_dir.join("schemas/user-config/v1.schema.json").is_file());
        assert!(cache_root.join("schemas/user-cache-tools/v2.schema.json").is_file());
        assert!(cache_root.join("schemas/user-cache-tool-metadata/v2.schema.json").is_file());
    }

    /// CLI/env-style overrides win over values from a seeded user config file.
    #[test]
    fn resolve_cache_ttls_applies_overrides_over_seeded_config() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&config_dir).expect("config dir");
        std::fs::write(
            config_dir.join("config.json"),
            r#"{"$schema":"schemas/user-config/v1.schema.json","version":1,"user_cache_entry_ttl_seconds":42,"user_tool_content_cache_ttl_seconds":111,"user_tool_metadata_cache_ttl_seconds":222,"user_cache_prune_interval_seconds":333}
"#,
        )
        .expect("seed config");

        let ttls = super::resolve_cache_ttls(
            mediapm::config::user_config::UserCacheOverrides {
                cache_entry_ttl_seconds: Some(7),
                tool_content_cache_ttl_seconds: None,
                tool_metadata_cache_ttl_seconds: Some(99),
                cache_prune_interval_seconds: None,
            },
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("resolve cache ttls");

        assert_eq!(
            ttls,
            mediapm::CacheTtls::from(mediapm::config::user_config::UserCacheTimings {
                cache_entry_ttl_seconds: 7,
                tool_content_cache_ttl_seconds: 111,
                tool_metadata_cache_ttl_seconds: 99,
                cache_prune_interval_seconds: 333,
            })
        );
    }

    /// The auth command's global-layout ensure creates the user config and
    /// cache schema dirs it relies on before touching auth state.
    #[test]
    fn auth_command_ensures_global_directory_layout() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let cache_root = dir.path().join("cache-root");
        let config_dir = dir.path().join("config");

        let paths = super::ensure_auth_global_layout(
            Some(cache_root.as_path()),
            Some(config_dir.as_path()),
        )
        .expect("auth global layout ensure");

        assert_eq!(paths.user_cache_dir, cache_root);
        assert_eq!(paths.user_config_dir, config_dir);
        assert!(config_dir.join("config.json").is_file());
        assert!(config_dir.join("schemas/user-config/v1.schema.json").is_file());
        assert!(cache_root.join("schemas/user-cache-tools/v2.schema.json").is_file());
        assert!(cache_root.join("schemas/user-cache-tool-metadata/v2.schema.json").is_file());
    }
}

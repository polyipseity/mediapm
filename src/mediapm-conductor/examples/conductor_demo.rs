//! Persistent conductor demo exercising builtin tools.
//!
//! This example demonstrates a complete conductor run loop:
//! - writes a config document via `encode_document`,
//! - runs one workflow using `Conductor`,
//! - runs it a second time to demonstrate cache reuse,
//! - prints run summaries to stdout.

mod support;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use mediapm_cas::FileSystemCas;
use mediapm_conductor::{
    Conductor, NickelDocument, RunWorkflowOptions, RuntimeStoragePaths, WorkflowSpec,
    WorkflowStepSpec, config::versions::encode_document, instance_key_secret::ResolvedSecretMode,
};
use mediapm_utils::report::{
    format_example_end, format_example_section, format_example_start, format_report_block,
    format_rule,
};

#[cfg(feature = "progress")]
use mediapm_utils::progress::ProgressTerminal;

use support::{ExampleResult, ExampleRoots, echo_tool, example_args, write_text_file};

fn build_document() -> NickelDocument {
    use mediapm_utils::Value::Resolved;

    NickelDocument {
        tools: Resolved::Explicit(BTreeMap::from([("echo@v1".into(), echo_tool())])),
        workflows: Resolved::Explicit(vec![WorkflowSpec {
            name: "demo_workflow".into(),
            display_name: Resolved::Explicit(Some("Demo Workflow".into())),
            description: Resolved::Explicit(Some(
                "A simple demo workflow with an echo step".into(),
            )),
            steps: Resolved::Explicit(vec![WorkflowStepSpec {
                id: "greeting".into(),
                tool: "echo@v1".into(),
                inputs: Resolved::Explicit(BTreeMap::from([(
                    "text".into(),
                    "Hello from conductor demo!".into(),
                )])),
                outputs: Resolved::Explicit(BTreeMap::from([(
                    "result".into(),
                    mediapm_conductor::OutputCaptureSpec {
                        name: "result".into(),
                        capture: mediapm_conductor::config::CaptureKind::Stdout,
                        save: Resolved::Explicit(mediapm_conductor::SaveMode::Full),
                        allow_empty: Resolved::Explicit(false),
                    },
                )])),
                runtime: Resolved::Explicit(Some(mediapm_conductor::config::StepRuntime {
                    max_retries: Resolved::Explicit(Some(0)),
                })),
                depends_on: Resolved::Explicit(Vec::new()),
            }]),
        }]),
        ..NickelDocument::default()
    }
}

/// Runs the demo workflow twice to show instance reuse.
///
/// Uses the caller's resolved workspace root. Shuts the conductor down before
/// returning: `Conductor::shutdown` awaits the background pass that would
/// otherwise write into the caller's removed directory.
async fn run_demo(roots: &ExampleRoots) -> ExampleResult<()> {
    let root = roots.workspace_root.as_path();
    let cas_root = root.join("cas-store");
    fs::create_dir_all(root)?;

    let config_path = root.join("conductor.ncl");
    let doc = build_document();
    let encoded = String::from_utf8(encode_document(doc)?)?;
    write_text_file(&config_path, &encoded)?;

    println!("{}", format_example_start("conductor_demo"));
    println!(
        "{}",
        format_example_section("start", [format!("workspace root: {}", root.display())])
    );

    // First run: fresh conductor lifecycle.
    let (first_options, _first_terminal) = run_options_with_progress();
    println!("{}", format_rule("first run"));
    let first_conductor = Conductor::new(
        RuntimeStoragePaths::new(root),
        FileSystemCas::open(&cas_root).await?,
        ResolvedSecretMode::Unkeyed,
        None,
    );
    let first_summary = first_conductor.run_workflow("demo_workflow", first_options).await?;
    let first_failed = first_summary.failed_steps + first_summary.blocked_steps;
    println!(
        "{}",
        format_report_block(
            "summary",
            &[
                ("executed", &first_summary.executed_steps),
                ("cached", &first_summary.cached_steps),
                ("failed", &first_failed),
            ],
        )
    );
    first_conductor.shutdown().await?;
    drop(_first_terminal);

    // Second run: fresh conductor lifecycle, same workspace root.
    let (second_options, _second_terminal) = run_options_with_progress();
    println!("{}", format_rule("second run"));
    let second_conductor = Conductor::new(
        RuntimeStoragePaths::new(root),
        FileSystemCas::open(&cas_root).await?,
        ResolvedSecretMode::Unkeyed,
        None,
    );
    let second_summary = second_conductor.run_workflow("demo_workflow", second_options).await?;
    let second_failed = second_summary.failed_steps + second_summary.blocked_steps;
    println!(
        "{}",
        format_report_block(
            "summary",
            &[
                ("executed", &second_summary.executed_steps),
                ("cached", &second_summary.cached_steps),
                ("failed", &second_failed),
            ],
        )
    );
    second_conductor.shutdown().await?;
    drop(_second_terminal);

    // The demo's contract is that a second run against an unchanged workspace
    // is fully cached. Instance keys are content-derived (the wall-clock term
    // left impure keys in the impure-semantics revision), so every step must
    // be a cache hit: zero executed steps and no failures. `force_rerun` is
    // the explicit opt-in to re-execution, which this demo never sets.
    assert_eq!(
        second_summary.executed_steps, 0,
        "second demo run must execute no steps; first summary: {first_summary:?}"
    );
    assert_eq!(
        second_summary.cached_steps, second_summary.total_steps,
        "second demo run must serve every step from cache; summary: {second_summary:?}"
    );
    assert_eq!(
        second_summary.failed_steps, 0,
        "second demo run must fail no steps; summary: {second_summary:?}"
    );
    assert!(
        first_summary.executed_steps > 0,
        "first demo run must execute the workflow; summary: {first_summary:?}"
    );

    println!("{}", format_example_section("result", ["second run: fully cached"]));
    println!("{}", format_example_end("conductor_demo"));

    Ok(())
}

/// Build run options that own a workflow progress screen: a fixed overall
/// bar (pinned at the bottom slot) plus one worker-slot spinner bar per
/// worker, created by the caller from a [`ProgressTerminal`].
///
/// The terminal is returned alongside the options because it owns the screen's
/// draw target: the caller must keep it alive for as long as the screen is in
/// use. Without the `progress` feature there is no screen to own, so the
/// second element is `()` and `main()` drops it immediately.
#[cfg(feature = "progress")]
fn run_options_with_progress() -> (RunWorkflowOptions, ProgressTerminal) {
    let terminal = ProgressTerminal::builder().build();
    let (group, overall) = terminal.screen().with_overall("running workflows", 1).build();
    let options = RunWorkflowOptions {
        progress_group: Some(Arc::new(group)),
        overall_bar: Some(Arc::new(overall)),
        ..RunWorkflowOptions::default()
    };
    (options, terminal)
}

/// Without the `progress` feature there is no progress screen; use defaults.
#[cfg(not(feature = "progress"))]
fn run_options_with_progress() -> (RunWorkflowOptions, ()) {
    (RunWorkflowOptions::default(), ())
}

#[tokio::main]
async fn main() -> ExampleResult<()> {
    let args = example_args();
    let roots = ExampleRoots::resolve_without_auth(&args, Path::new(env!("CARGO_MANIFEST_DIR")))?;
    run_demo(&roots).await
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use clap::Parser;
    use mediapm_example_support::ExampleRoots;

    use super::support::ExampleCli;

    /// Catches a parser change that drops or renames a shared example flag.
    #[test]
    fn conductor_demo_parses_common_flags_in_permuted_order() {
        let parsed = ExampleCli::try_parse_from([
            "conductor_demo",
            "--auth-file",
            "/fixtures/auth.json",
            "--keep",
            "--workspace-root",
            "/fixtures/workspace",
            "--cache-root",
            "/fixtures/cache",
        ])
        .expect("permuted common flags");
        assert_eq!(parsed.common.workspace_root, Some(PathBuf::from("/fixtures/workspace")));
        assert_eq!(parsed.common.cache_root, Some(PathBuf::from("/fixtures/cache")));
        assert_eq!(parsed.common.auth_file, Some(PathBuf::from("/fixtures/auth.json")));
        assert!(parsed.common.keep);
    }

    /// Catches a root-resolution change that ignores an explicitly supplied root.
    #[test]
    fn conductor_demo_resolves_roots_from_common_flags() {
        let parsed = ExampleCli::try_parse_from([
            "conductor_demo",
            "--cache-root",
            "/fixtures/cache",
            "--workspace-root",
            "/fixtures/workspace",
            "--auth-file",
            "/fixtures/auth.json",
        ])
        .expect("explicit common flags");
        let roots = ExampleRoots::resolve(&parsed.common, Path::new("/fixtures/conductor-crate"))
            .expect("explicit roots resolve without env or repo");
        let expected_workspace =
            std::path::absolute(Path::new("/fixtures/workspace")).expect("absolute fixture");
        let expected_cache =
            std::path::absolute(Path::new("/fixtures/cache")).expect("absolute fixture");
        let expected_auth =
            std::path::absolute(Path::new("/fixtures/auth.json")).expect("absolute fixture");
        assert_eq!(roots.workspace_root, expected_workspace);
        assert_eq!(roots.cache_root, expected_cache);
        assert_eq!(roots.auth_file, expected_auth);
    }

    /// Ensures the documented example entry point runs end to end via `main()`.
    #[test]
    fn main_is_exercised() {
        super::main().expect("example main should run to completion");
    }
}

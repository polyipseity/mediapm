//! Runtime diagnostics example for the conductor crate.
//!
//! This example builds a small fan-out/fan-in workflow DAG so the actor-backed
//! runtime has multiple scheduling decisions to record. It then prints the
//! diagnostics snapshot to stdout.

mod support;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use mediapm_cas::FileSystemCas;
use mediapm_conductor::{
    Conductor, NickelDocument, RunWorkflowOptions, RuntimeStoragePaths, WorkflowSpec,
    WorkflowStepSpec, config::versions::encode_document, instance_key_secret::ResolvedSecretMode,
};
use mediapm_utils::report::{
    format_example_end, format_example_section, format_example_start, format_report_block,
    format_rule,
};

use support::{ExampleResult, ExampleRoots, echo_tool, example_args, write_text_file};

fn build_document() -> NickelDocument {
    use mediapm_utils::Value::Resolved;

    // A small fan-out/fan-in workflow with multiple steps.
    NickelDocument {
        tools: Resolved::Explicit(BTreeMap::from([("echo@v1".into(), echo_tool())])),
        workflows: Resolved::Explicit(vec![WorkflowSpec {
            name: "diagnostics_demo".into(),
            display_name: Resolved::Explicit(None),
            description: Resolved::Explicit(Some(
                "Fan-out/fan-in workflow for diagnostics".into(),
            )),
            steps: Resolved::Explicit(vec![
                WorkflowStepSpec {
                    id: "step_a".into(),
                    tool: "echo@v1".into(),
                    inputs: Resolved::Explicit(BTreeMap::from([("text".into(), "step_a".into())])),
                    outputs: Resolved::Explicit(BTreeMap::from([(
                        "result".into(),
                        mediapm_conductor::OutputCaptureSpec {
                            name: "result".into(),
                            capture: mediapm_conductor::config::CaptureKind::Stdout,
                            save: Resolved::Explicit(mediapm_conductor::SaveMode::True),
                            allow_empty: Resolved::Explicit(false),
                        },
                    )])),
                    runtime: Resolved::Explicit(Some(mediapm_conductor::config::StepRuntime {
                        max_retries: Resolved::Explicit(Some(0)),
                    })),
                    depends_on: Resolved::Explicit(Vec::new()),
                },
                WorkflowStepSpec {
                    id: "step_b".into(),
                    tool: "echo@v1".into(),
                    inputs: Resolved::Explicit(BTreeMap::from([("text".into(), "step_b".into())])),
                    outputs: Resolved::Explicit(BTreeMap::from([(
                        "result".into(),
                        mediapm_conductor::OutputCaptureSpec {
                            name: "result".into(),
                            capture: mediapm_conductor::config::CaptureKind::Stdout,
                            save: Resolved::Explicit(mediapm_conductor::SaveMode::True),
                            allow_empty: Resolved::Explicit(false),
                        },
                    )])),
                    runtime: Resolved::Explicit(Some(mediapm_conductor::config::StepRuntime {
                        max_retries: Resolved::Explicit(Some(0)),
                    })),
                    depends_on: Resolved::Explicit(Vec::new()),
                },
                WorkflowStepSpec {
                    id: "step_c".into(),
                    tool: "echo@v1".into(),
                    inputs: Resolved::Explicit(BTreeMap::from([(
                        "text".into(),
                        "join:${step_output[\"step_a\"][\"result\"]}+${step_output[\"step_b\"][\"result\"]}".into(),
                    )])),
                    outputs: Resolved::Explicit(BTreeMap::new()),
                    runtime: Resolved::Explicit(Some(mediapm_conductor::config::StepRuntime {
                        max_retries: Resolved::Explicit(Some(0)),
                    })),
                    depends_on: Resolved::Explicit(vec!["step_a".into(), "step_b".into()]),
                },
            ]),
        }]),
        ..NickelDocument::default()
    }
}

/// Runs the demo's workflow and prints its diagnostics.
///
/// Uses the caller's resolved workspace root. Shuts the conductor down before
/// returning: `Conductor::shutdown` awaits the background pass that would
/// otherwise write into the caller's removed directory.
async fn run_diagnostics_demo(roots: &ExampleRoots) -> ExampleResult<()> {
    let root = roots.workspace_root.as_path();
    let cas_root = root.join("cas-store");
    fs::create_dir_all(root)?;

    let config_path = root.join("conductor.ncl");
    let doc = build_document();
    let encoded = String::from_utf8(encode_document(doc)?)?;
    write_text_file(&config_path, &encoded)?;

    let conductor = Conductor::new(
        RuntimeStoragePaths::new(root),
        FileSystemCas::open(&cas_root).await?,
        ResolvedSecretMode::Unkeyed,
        None,
    );

    println!("{}", format_example_start("conductor_runtime_diagnostics"));
    println!(
        "{}",
        format_example_section("start", [format!("workspace root: {}", root.display())])
    );
    println!("{}", format_rule("run"));
    let summary = conductor.run_workflow("diagnostics_demo", RunWorkflowOptions::default()).await?;
    let failed = summary.failed_steps + summary.blocked_steps;
    println!(
        "{}",
        format_report_block(
            "summary",
            &[
                ("executed", &summary.executed_steps),
                ("cached", &summary.cached_steps),
                ("failed", &failed),
            ],
        )
    );

    println!("{}", format_rule("diagnostics"));
    let diagnostics = conductor.get_runtime_diagnostics().await?;
    println!(
        "{}",
        format_report_block(
            "runtime diagnostics",
            &[
                ("pending", &diagnostics.pending_steps),
                ("executing", &diagnostics.executing_steps),
                ("completed", &diagnostics.completed_steps),
                ("failed", &diagnostics.failed_steps),
            ],
        )
    );

    conductor.shutdown().await?;

    println!("{}", format_example_section("result", ["runtime diagnostics: collected"]));
    println!("{}", format_example_end("conductor_runtime_diagnostics"));

    Ok(())
}

#[tokio::main]
async fn main() -> ExampleResult<()> {
    let args = example_args();
    let roots = ExampleRoots::resolve_without_auth(&args, Path::new(env!("CARGO_MANIFEST_DIR")))?;
    run_diagnostics_demo(&roots).await
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use clap::Parser;
    use mediapm_example_support::ExampleRoots;

    use super::support::ExampleCli;

    /// Catches a parser change that drops or renames a shared example flag.
    #[test]
    fn conductor_runtime_diagnostics_parses_common_flags_in_permuted_order() {
        let parsed = ExampleCli::try_parse_from([
            "conductor_runtime_diagnostics",
            "--cache-root",
            "/fixtures/cache",
            "--auth-file",
            "/fixtures/auth.json",
            "--workspace-root",
            "/fixtures/workspace",
            "--keep",
        ])
        .expect("permuted common flags");
        assert_eq!(parsed.common.workspace_root, Some(PathBuf::from("/fixtures/workspace")));
        assert_eq!(parsed.common.cache_root, Some(PathBuf::from("/fixtures/cache")));
        assert_eq!(parsed.common.auth_file, Some(PathBuf::from("/fixtures/auth.json")));
        assert!(parsed.common.keep);
    }

    /// Catches a root-resolution change that ignores an explicitly supplied root.
    #[test]
    fn conductor_runtime_diagnostics_resolves_roots_from_common_flags() {
        let parsed = ExampleCli::try_parse_from([
            "conductor_runtime_diagnostics",
            "--workspace-root",
            "/fixtures/workspace",
            "--auth-file",
            "/fixtures/auth.json",
            "--cache-root",
            "/fixtures/cache",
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

//! Cache-hit and re-materialization example for the conductor crate.
//!
//! This example demonstrates:
//! - a workflow whose second run is served entirely from the instance cache,
//! - re-materialization: a later caller that requires an output the cached
//!   instance never recorded forces the step to execute again.
//!
//! The two workflows share a step whose material is identical — same tool, same
//! input, no content map — so both derive the same instance key. The declared
//! output set is deliberately *not* key material: `workflow_a`'s step declares
//! no outputs, `workflow_b`'s declares `result`. Reusing `workflow_a`'s
//! instance for `workflow_b` is therefore impossible even though the key
//! matches, because that instance recorded no `result` for a dependent to bind.

mod support;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use mediapm_cas::FileSystemCas;
use mediapm_conductor::{
    Conductor, InputBinding, NickelDocument, RunSummary, RunWorkflowOptions, RuntimeStoragePaths,
    WorkflowSpec, WorkflowStepSpec, config::versions::encode_document,
    instance_key_secret::ResolvedSecretMode,
};
use mediapm_utils::report::{
    format_example_end, format_example_section, format_example_start, format_report_block,
    format_rule,
};

use support::{ExampleResult, ExampleRoots, echo_tool, example_args, write_text_file};

#[allow(clippy::too_many_lines)]
fn build_document() -> NickelDocument {
    NickelDocument {
        tools: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
            "echo@v1".to_string(),
            echo_tool(),
        )])),
        workflows: mediapm_utils::value::Resolved::Explicit(vec![
            WorkflowSpec {
                name: "workflow_a".to_string(),
                display_name: mediapm_utils::value::Resolved::Explicit(None),
                description: mediapm_utils::value::Resolved::Explicit(Some(
                    "no declared outputs".to_string(),
                )),
                steps: mediapm_utils::value::Resolved::Explicit(vec![
                    WorkflowStepSpec {
                        id: "shared_a".to_string(),
                        tool: "echo@v1".to_string(),
                        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                            "text".to_string(),
                            InputBinding::String("hello".to_string()),
                        )])),
                        // Declares nothing, so its instance records no output
                        // and cannot serve a caller that requires one.
                        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        runtime: mediapm_utils::value::Resolved::Explicit(Some(
                            mediapm_conductor::config::StepRuntime {
                                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                            },
                        )),
                        depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
                    },
                    WorkflowStepSpec {
                        id: "consumer_a".to_string(),
                        tool: "echo@v1".to_string(),
                        // A literal input: there is no recorded output to bind,
                        // and a `${step_output["shared_a"][...]}` reference would
                        // fail to resolve on every run.
                        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                            "text".to_string(),
                            InputBinding::String(
                                "consumer after a run that declared no outputs".to_string(),
                            ),
                        )])),
                        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        runtime: mediapm_utils::value::Resolved::Explicit(Some(
                            mediapm_conductor::config::StepRuntime {
                                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                            },
                        )),
                        depends_on: mediapm_utils::value::Resolved::Explicit(vec![
                            "shared_a".to_string(),
                        ]),
                    },
                ]),
            },
            WorkflowSpec {
                name: "workflow_b".to_string(),
                display_name: mediapm_utils::value::Resolved::Explicit(None),
                description: mediapm_utils::value::Resolved::Explicit(Some(
                    "declares the output its consumer binds".to_string(),
                )),
                steps: mediapm_utils::value::Resolved::Explicit(vec![
                    WorkflowStepSpec {
                        id: "shared_b".to_string(),
                        tool: "echo@v1".to_string(),
                        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                            "text".to_string(),
                            InputBinding::String("hello".to_string()),
                        )])),
                        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                            "result".to_string(),
                            mediapm_conductor::OutputCaptureSpec {
                                name: "result".to_string(),
                                capture: mediapm_conductor::config::CaptureKind::Stdout,
                                save: mediapm_utils::value::Resolved::Explicit(
                                    mediapm_conductor::SaveMode::True,
                                ),
                                allow_empty: mediapm_utils::value::Resolved::Explicit(false),
                            },
                        )])),
                        runtime: mediapm_utils::value::Resolved::Explicit(Some(
                            mediapm_conductor::config::StepRuntime {
                                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                            },
                        )),
                        depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
                    },
                    WorkflowStepSpec {
                        id: "consumer_b".to_string(),
                        tool: "echo@v1".to_string(),
                        inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::from([(
                            "text".to_string(),
                            InputBinding::String(
                                "${step_output[\"shared_b\"][\"result\"]}".to_string(),
                            ),
                        )])),
                        outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                        runtime: mediapm_utils::value::Resolved::Explicit(Some(
                            mediapm_conductor::config::StepRuntime {
                                max_retries: mediapm_utils::value::Resolved::Explicit(Some(0)),
                            },
                        )),
                        depends_on: mediapm_utils::value::Resolved::Explicit(vec![
                            "shared_b".to_string(),
                        ]),
                    },
                ]),
            },
        ]),
        ..NickelDocument::default()
    }
}

/// Prints one run's counters as a report block, through the shared vocabulary.
///
/// Failed folds in blocked, as the product's workflow line does: a blocked
/// step never ran because an ancestor failed, so it is the same lost work.
fn print_run_summary(summary: &RunSummary) {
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
}

/// Runs two workflows to show instance reuse and re-materialization.
///
/// Uses the caller's resolved workspace root. Shuts the conductor down before
/// returning: `Conductor::shutdown` awaits the background pass that would
/// otherwise write into the caller's removed directory.
async fn run_cache_and_rematerialization_demo(roots: &ExampleRoots) -> ExampleResult<()> {
    let root = roots.workspace_root.as_path();
    let cas_root = root.join("cas-store");

    fs::create_dir_all(root)?;
    let config_path = root.join("conductor.ncl");
    let doc = build_document();
    let encoded = String::from_utf8(encode_document(doc)?)?;
    write_text_file(&config_path, &encoded)?;

    println!("{}", format_example_start("conductor_cache_and_rematerialization"));
    println!(
        "{}",
        format_example_section("start", [format!("workspace root: {}", root.display())])
    );

    // Each workflow run uses a fresh conductor lifecycle on the same root.
    println!("{}", format_rule("workflow_a: first run"));
    let conductor = Conductor::new(
        RuntimeStoragePaths::new(root),
        FileSystemCas::open(&cas_root).await?,
        ResolvedSecretMode::Unkeyed,
        None,
    );
    let first_run = conductor.run_workflow("workflow_a", RunWorkflowOptions::default()).await?;
    print_run_summary(&first_run);
    conductor.shutdown().await?;

    println!("{}", format_rule("workflow_a: second run"));
    let conductor = Conductor::new(
        RuntimeStoragePaths::new(root),
        FileSystemCas::open(&cas_root).await?,
        ResolvedSecretMode::Unkeyed,
        None,
    );
    let second_run = conductor.run_workflow("workflow_a", RunWorkflowOptions::default()).await?;
    print_run_summary(&second_run);
    conductor.shutdown().await?;

    // Idempotency contract: an immediate second run against an unchanged
    // workspace is fully cached. Instance keys are content-derived, so the
    // re-run must execute nothing and serve every step from cache.
    assert_eq!(
        first_run.cached_steps, 0,
        "first run must execute everything from cold cache; summary: {first_run:?}"
    );
    assert!(
        first_run.executed_steps > 0,
        "first run must execute the workflow; summary: {first_run:?}"
    );
    assert_eq!(first_run.failed_steps, 0, "first run must fail no steps; summary: {first_run:?}");
    assert_eq!(
        second_run.executed_steps, 0,
        "second run must execute no steps; summary: {second_run:?}"
    );
    assert!(second_run.cached_steps > 0, "second run must hit the cache; summary: {second_run:?}");
    assert_eq!(
        second_run.failed_steps, 0,
        "second run must fail no steps; summary: {second_run:?}"
    );

    println!("{}", format_rule("workflow_b: first run"));
    let conductor = Conductor::new(
        RuntimeStoragePaths::new(root),
        FileSystemCas::open(&cas_root).await?,
        ResolvedSecretMode::Unkeyed,
        None,
    );
    let third_run = conductor.run_workflow("workflow_b", RunWorkflowOptions::default()).await?;
    print_run_summary(&third_run);
    conductor.shutdown().await?;

    // `shared_b` derives the same instance key as `shared_a`, yet it cannot
    // reuse that instance: the caller binds `result`, and the cached instance
    // recorded no such output. The probe rejects it, the step re-executes, and
    // the fresh instance records the output its dependent needs — the
    // re-materialization this example is named for. Both steps execute because
    // `consumer_b` also takes material `consumer_a` never used.
    assert!(
        third_run.failed_steps == 0 && third_run.executed_steps == 2 && third_run.cached_steps == 0,
        "workflow_b must re-execute both steps rather than reuse instances that cannot serve it; \
         summary: {third_run:?}"
    );

    // Re-materialization converged: the instance now records `result`, so the
    // same workflow is fully cached on its next run. Without this half, an
    // example that re-executed forever would look identical.
    println!("{}", format_rule("workflow_b: second run"));
    let conductor = Conductor::new(
        RuntimeStoragePaths::new(root),
        FileSystemCas::open(&cas_root).await?,
        ResolvedSecretMode::Unkeyed,
        None,
    );
    let fourth_run = conductor.run_workflow("workflow_b", RunWorkflowOptions::default()).await?;
    print_run_summary(&fourth_run);
    conductor.shutdown().await?;

    assert!(
        fourth_run.failed_steps == 0
            && fourth_run.executed_steps == 0
            && fourth_run.cached_steps == 2,
        "once the required output is recorded, the workflow must be served from cache; summary: \
         {fourth_run:?}"
    );

    println!("{}", format_example_section("result", ["re-materialization: converged"]));
    println!("{}", format_example_end("conductor_cache_and_rematerialization"));

    Ok(())
}

#[tokio::main]
async fn main() -> ExampleResult<()> {
    let args = example_args();
    let roots = ExampleRoots::resolve_without_auth(&args, Path::new(env!("CARGO_MANIFEST_DIR")))?;
    run_cache_and_rematerialization_demo(&roots).await
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use clap::Parser;
    use mediapm_example_support::ExampleRoots;

    use super::support::ExampleCli;

    /// Catches a parser change that drops or renames a shared example flag.
    #[test]
    fn conductor_cache_and_rematerialization_parses_common_flags_in_permuted_order() {
        let parsed = ExampleCli::try_parse_from([
            "conductor_cache_and_rematerialization",
            "--workspace-root",
            "/fixtures/workspace",
            "--keep",
            "--cache-root",
            "/fixtures/cache",
            "--auth-file",
            "/fixtures/auth.json",
        ])
        .expect("permuted common flags");
        assert_eq!(parsed.common.workspace_root, Some(PathBuf::from("/fixtures/workspace")));
        assert_eq!(parsed.common.cache_root, Some(PathBuf::from("/fixtures/cache")));
        assert_eq!(parsed.common.auth_file, Some(PathBuf::from("/fixtures/auth.json")));
        assert!(parsed.common.keep);
    }

    /// Catches a root-resolution change that ignores an explicitly supplied root.
    #[test]
    fn conductor_cache_and_rematerialization_resolves_roots_from_common_flags() {
        let parsed = ExampleCli::try_parse_from([
            "conductor_cache_and_rematerialization",
            "--auth-file",
            "/fixtures/auth.json",
            "--cache-root",
            "/fixtures/cache",
            "--workspace-root",
            "/fixtures/workspace",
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

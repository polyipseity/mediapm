//! Integration tests for the centralized output primitives and per-phase
//! sync observer wiring.

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    use mediapm::output::observer::{materialization_icon, workflow_icon};
    use mediapm::output::{
        SyncOutcome, ToolSyncOutcome, render_summary_diagnostics, render_sync_summary,
        sync_outcome, sync_summary_icon, sync_summary_is_incomplete, tool_sync_counters,
        tool_sync_icon, tool_sync_outcome,
    };
    use mediapm::{
        MaterializationSyncSummary, MediaPmError, MediaRuntimeStorage, MediaSourceSpec, MediaStep,
        MediaStepTool, OutputVariantValue, SyncLibraryOptions, SyncPhaseObserver, SyncPhaseReport,
        SyncPhaseTimeouts, SyncProgressOverrides, SyncStep, SyncSummary, ToolsSyncSummary,
        TransformInputValue, WorkflowSyncSummary, YtDlpOutputVariantConfig, media_id_from_uri,
    };
    use mediapm_utils::report::{StatusIcon, format_duration, format_result_line};
    use url::Url;

    use crate::common::{
        service_with_cache, sync_library_with_test_terminal, test_progress_terminal,
    };
    use crate::int::sync_idempotency_double_run::{SOURCE_URI, seed_probe_workspace};

    /// Observer that records every phase report it receives, for assertion.
    struct RecordingObserver {
        reports: Arc<Mutex<Vec<SyncPhaseReport>>>,
    }

    impl RecordingObserver {
        fn new(reports: Arc<Mutex<Vec<SyncPhaseReport>>>) -> Self {
            Self { reports }
        }
    }

    impl SyncPhaseObserver for RecordingObserver {
        fn on_phase(&self, report: SyncPhaseReport) {
            self.reports.lock().unwrap().push(report);
        }
    }

    /// Observer that records run announcements and phase reports in order.
    struct RunStartObserver {
        events: Arc<Mutex<Vec<String>>>,
    }

    impl SyncPhaseObserver for RunStartObserver {
        fn on_phase(&self, report: SyncPhaseReport) {
            let name = match report {
                SyncPhaseReport::Tools(_) => "tools",
                SyncPhaseReport::Workflow(_) => "workflow",
                SyncPhaseReport::Materialization(_) => "materialization",
            };
            self.events.lock().unwrap().push(format!("phase:{name}"));
        }

        fn on_workflow_run_start(&self, step_outputs_run: &std::path::Path) {
            self.events.lock().unwrap().push(format!("run:{}", step_outputs_run.display()));
        }
    }

    /// Sink that records rendered diagnostics.
    #[derive(Default)]
    struct CapturingSink {
        warnings: Mutex<Vec<String>>,
        errors: Mutex<Vec<String>>,
    }

    impl mediapm_utils::report::DiagnosticSink for CapturingSink {
        fn emit_warning(&self, line: &str) {
            self.warnings.lock().unwrap().push(line.to_owned());
        }

        fn emit_error(&self, block: &str) {
            self.errors.lock().unwrap().push(block.to_owned());
        }
    }

    /// Runs one sync with a [`RunStartObserver`], returning the summary and
    /// the events in the order the sync produced them.
    async fn sync_recording_run_starts(
        service: &mut mediapm::MediaPmService<mediapm_cas::FileSystemCas>,
    ) -> (SyncSummary, Vec<String>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        let summary = Box::pin(service.sync_library_with_progress_overrides(
            SyncLibraryOptions {
                observer: Some(Arc::new(RunStartObserver { events: Arc::clone(&events) })),
                ..SyncLibraryOptions::default()
            },
            SyncProgressOverrides { terminal: Some(test_progress_terminal()), no_progress: true },
        ))
        .await
        .expect("library sync");
        let events = events.lock().unwrap().clone();
        (summary, events)
    }

    /// The conductor-prepared run folder is announced once per managed
    /// workflow, before the workflow phase reports, and it is the folder the
    /// summary carries for JSON and library consumers. An all-cached re-run
    /// announces its own empty folder once and prints no end-of-sync repeat.
    #[tokio::test]
    async fn the_workflow_run_folder_is_announced_before_the_workflow_phase_report() {
        let (mut service, _root, _cache) =
            service_with_cache(MediaRuntimeStorage::default()).await.expect("service");
        let uri = Url::parse(SOURCE_URI).expect("source URI must parse");
        seed_probe_workspace(&mut service, &uri).await.expect("seed probe workspace");

        let (first, first_events) = Box::pin(sync_recording_run_starts(&mut service)).await;
        let runs: Vec<&String> =
            first_events.iter().filter(|event| event.starts_with("run:")).collect();
        assert_eq!(runs.len(), 1, "one managed workflow is announced once: {first_events:?}");
        let run_dir = PathBuf::from(runs[0].strip_prefix("run:").expect("the run prefix"));
        assert!(run_dir.is_dir(), "the announced folder exists: {}", run_dir.display());
        assert_eq!(
            first.step_outputs_dirs,
            vec![run_dir.clone()],
            "the summary carries the announced folder: {first:?}"
        );
        assert_eq!(
            mediapm::output::render_step_outputs_line(&run_dir),
            format!("\u{2192} step outputs: {}", run_dir.display()),
            "the announcement is the shared note line at column 0"
        );
        let run_at =
            first_events.iter().position(|event| event.starts_with("run:")).expect("run event");
        let workflow_at = first_events
            .iter()
            .position(|event| event == "phase:workflow")
            .expect("workflow phase event");
        assert!(
            run_at < workflow_at,
            "the announcement precedes the workflow phase report: {first_events:?}"
        );

        let (second, second_events) = Box::pin(sync_recording_run_starts(&mut service)).await;
        assert_eq!(second.workflow.executed, 0, "the re-run is all cached: {second:?}");
        let rerun_starts: Vec<&String> =
            second_events.iter().filter(|event| event.starts_with("run:")).collect();
        assert_eq!(
            rerun_starts.len(),
            1,
            "the all-cached re-run announces its prepared folder once: {second_events:?}"
        );
        let rerun_dir =
            PathBuf::from(rerun_starts[0].strip_prefix("run:").expect("the run prefix"));
        assert_ne!(rerun_dir, run_dir, "each run gets its own folder");
        assert!(rerun_dir.is_dir(), "the prepared folder exists: {}", rerun_dir.display());
        let entries: Vec<String> = std::fs::read_dir(&rerun_dir)
            .expect("read the prepared folder")
            .map(|entry| entry.expect("dir entry").file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            entries,
            vec!["manifest.json".to_owned()],
            "an all-cached re-run writes only the manifest, no captured payload file"
        );
        let rendered = [
            mediapm::output::render_sync_step_line(mediapm::SyncStep::Tools, &second),
            mediapm::output::render_sync_step_line(mediapm::SyncStep::Workflow, &second),
            mediapm::output::render_sync_step_line(mediapm::SyncStep::Materialize, &second),
        ]
        .join("\n");
        assert!(
            !rendered.contains("step outputs:"),
            "step summary lines never repeat the folder at the end"
        );

        service.shutdown().await.expect("service shutdown");
    }

    /// A failed run still delivers the caller's step-outputs failure through
    /// the diagnostic sink.
    ///
    /// A successful run renders that warning from its summary; a failed one
    /// returns no summary. Conductor emits the allocation warning through the
    /// diagnostic sink, so the sink is the channel that must still receive it.
    /// The blocked outputs root makes the service's own allocation fail, and the
    /// zero workflow budget makes the run fail after it: exactly the pairing
    /// that used to drop the message. The timeout stays typed.
    #[tokio::test]
    async fn a_failed_run_still_delivers_the_caller_step_outputs_warning() {
        let (mut service, _root, _cache) =
            service_with_cache(MediaRuntimeStorage::default()).await.expect("service");
        let outputs_root = service.paths().runtime_root.join("outputs");
        std::fs::create_dir_all(outputs_root.parent().expect("runtime root has a parent"))
            .expect("create the runtime root");
        std::fs::write(&outputs_root, b"a file where the outputs root should be")
            .expect("block the outputs root");
        let uri = Url::parse(SOURCE_URI).expect("source URI must parse");
        seed_probe_workspace(&mut service, &uri).await.expect("seed probe workspace");
        let sink = Arc::new(CapturingSink::default());

        let error = Box::pin(service.sync_library_with_progress_overrides(
            SyncLibraryOptions {
                diagnostic_sink: Some(sink.clone()),
                phase_timeouts: SyncPhaseTimeouts {
                    workflow: Some(std::time::Duration::ZERO),
                    ..SyncPhaseTimeouts::default()
                },
                steps: vec![SyncStep::Tools, SyncStep::Workflow],
                ..SyncLibraryOptions::default()
            },
            SyncProgressOverrides { terminal: Some(test_progress_terminal()), no_progress: true },
        ))
        .await
        .expect_err("a zero workflow budget cannot outlast the first managed workflow");

        assert!(
            matches!(
                error,
                MediaPmError::PhaseTimeout { phase: SyncStep::Workflow, budget_secs: 0 }
            ),
            "the run timeout keeps its own variant: {error:?}"
        );
        let warnings = sink.warnings.lock().unwrap().clone();
        assert_eq!(warnings.len(), 1, "exactly one warning is owed: {warnings:?}");
        assert!(
            warnings[0].contains("step outputs:"),
            "the warning keeps the summary's wording: {warnings:?}"
        );

        service.shutdown().await.expect("service shutdown");
    }

    /// `format_result_line` produces the expected `icon op k=v` shape.
    #[test]
    fn format_result_line_matches_expected() {
        let line = format_result_line(
            StatusIcon::Success,
            "sync report",
            &[("executed", &3 as &dyn std::fmt::Display), ("cached", &2)],
            None,
        );
        assert!(line.contains("✓"));
        assert!(line.contains("sync report"));
        assert!(line.contains("executed=3"));
        assert!(line.contains("cached=2"));
    }

    /// `format_duration` correctness for a known duration.
    #[test]
    fn format_duration_known_value() {
        let d = std::time::Duration::from_secs(42);
        assert_eq!(format_duration(d), "42s");
    }

    /// The Tools result line is the shared compact vocabulary.
    ///
    /// Built through `tool_sync_counters`, the mapping the CLI printer and the
    /// sync report both read, so a drift between the two surfaces fails here.
    /// `pruned_tools` is deliberately nonzero in the input and absent from the
    /// line: pruning is the retirement half of an update.
    #[test]
    fn tools_phase_line_shape() {
        let s = ToolsSyncSummary {
            added_tools: 2,
            updated_tools: 1,
            pruned_tools: 4,
            removed_tools: 0,
            unchanged_tools: 3,
            failed_tools: 0,
            notices: Vec::new(),
            warnings: vec![],
            elapsed: std::time::Duration::ZERO,
        };
        let counters = tool_sync_counters(&s);
        let fields: Vec<(&str, &dyn std::fmt::Display)> =
            counters.iter().map(|(name, value)| (*name, value as &dyn std::fmt::Display)).collect();
        let line = format_result_line(tool_sync_icon(&s), "tools synced", &fields, None);
        assert_eq!(line, "\u{2713} tools synced    added=2  updated=1  unchanged=3  removed=0");
        assert!(!line.contains("pruned"), "pruning folds into the update: {line}");
    }

    /// The workflow phase printer writes warnings and errors through the one
    /// diagnostics renderer. An aggregate warning and a failed-step error must
    /// keep their distinct line shapes.
    #[test]
    fn workflow_phase_printer_renders_shared_diagnostics() {
        let summary = WorkflowSyncSummary {
            warnings: vec!["workflow 'w' had 2 failed step(s)".to_string()],
            errors: vec!["workflow 'w' step 'step-1' failed: boom".to_string()],
            ..WorkflowSyncSummary::default()
        };

        assert_eq!(
            render_summary_diagnostics(&summary.warnings, &summary.errors),
            concat!(
                "Δ workflow 'w' had 2 failed step(s)\n",
                "✗ workflow 'w' step 'step-1' failed: boom\n"
            ),
            "both phase lines must use the shared renderer's shapes: {summary:?}"
        );
    }

    /// A failed workflow step makes the workflow phase line an error.
    ///
    /// The icon comes from `workflow_icon`, the function the observer calls.
    #[test]
    fn workflow_phase_line_is_an_error_when_a_step_failed() {
        let s = WorkflowSyncSummary {
            executed_steps: 3,
            cached_steps: 0,
            failed_steps: 1,
            ..WorkflowSyncSummary::default()
        };
        let icon = workflow_icon(&s);
        assert_eq!(icon, StatusIcon::Error, "summary: {s:?}");

        let idle = WorkflowSyncSummary {
            executed_steps: 0,
            cached_steps: 0,
            failed_steps: 0,
            ..WorkflowSyncSummary::default()
        };
        assert_eq!(workflow_icon(&idle), StatusIcon::NoChange, "summary: {idle:?}");

        let ran = WorkflowSyncSummary {
            executed_steps: 2,
            cached_steps: 1,
            failed_steps: 0,
            ..WorkflowSyncSummary::default()
        };
        assert_eq!(workflow_icon(&ran), StatusIcon::Success, "summary: {ran:?}");
    }

    /// Builds a tool-sync summary, leaving every count the rule does not read
    /// at zero.
    fn tools_sync_summary(warnings: Vec<String>) -> ToolsSyncSummary {
        ToolsSyncSummary {
            added_tools: 0,
            updated_tools: 0,
            pruned_tools: 0,
            removed_tools: 0,
            unchanged_tools: 0,
            failed_tools: 0,
            notices: Vec::new(),
            warnings,
            elapsed: std::time::Duration::from_secs(0),
        }
    }

    /// A tool that failed to provision makes the tool-sync line an error.
    ///
    /// The failed count carries it: a run that registered two tools and failed
    /// on a third looks the same by registered count as one that registered
    /// three, so the shortfall needs its own field. The warning beside it does
    /// not downgrade the answer.
    #[test]
    fn tool_sync_line_is_an_error_when_a_tool_failed_to_provision() {
        let s = ToolsSyncSummary {
            added_tools: 2,
            failed_tools: 1,
            notices: Vec::new(),
            warnings: vec!["tool nonexistent-tool: no provider registered".to_string()],
            ..tools_sync_summary(vec![])
        };
        assert_eq!(tool_sync_icon(&s), StatusIcon::Error, "summary: {s:?}");
        assert_eq!(tool_sync_outcome(&s), ToolSyncOutcome::Error, "summary: {s:?}");

        let line = format_result_line(
            tool_sync_icon(&s),
            "tools synced",
            &[("added", &s.added_tools as &dyn std::fmt::Display), ("updated", &s.updated_tools)],
            None,
        );
        assert!(line.contains(StatusIcon::Error.glyph()), "line: {line}");
    }

    /// Warnings alone stay the yellow notice state.
    ///
    /// A backfill or a hint is not a failed tool, so it must not turn the line
    /// into the shortfall glyph now that a failed count exists.
    #[test]
    fn tool_sync_line_is_a_warning_when_the_pass_only_warned() {
        let s = tools_sync_summary(vec!["backfilled resolved fields for 3 tool(s)".to_string()]);
        assert_eq!(tool_sync_icon(&s), StatusIcon::Warning, "summary: {s:?}");
        assert_eq!(tool_sync_outcome(&s), ToolSyncOutcome::Warning, "summary: {s:?}");
    }

    /// The counterpart: a run that registered what it wanted is clean.
    ///
    /// Without this, a rule that warned on every tool sync satisfies the test
    /// above. Skipped tools are part of a clean run, so they are in the second
    /// summary here too.
    #[test]
    fn tool_sync_line_is_a_success_when_every_tool_provisioned() {
        let s =
            ToolsSyncSummary { added_tools: 2, unchanged_tools: 1, ..tools_sync_summary(vec![]) };
        assert_eq!(tool_sync_icon(&s), StatusIcon::Success, "summary: {s:?}");
        assert_eq!(tool_sync_outcome(&s), ToolSyncOutcome::Clean, "summary: {s:?}");
    }

    /// Builds a whole-run summary, leaving every field the rules under test do
    /// not name at zero.
    fn sync_summary(
        executed: usize,
        materialized: usize,
        skipped: usize,
        missing: usize,
        failed_steps: usize,
    ) -> SyncSummary {
        SyncSummary {
            version: mediapm::SYNC_REPORT_VERSION,
            tools: mediapm::ToolsStep::default(),
            steps: vec![],
            workflow: mediapm::WorkflowStep {
                executed,
                cached: 0,
                failed: failed_steps,
                blocked: 0,
                elapsed: std::time::Duration::ZERO,
            },
            materialize: mediapm::MaterializeStep {
                paths: materialized,
                skipped,
                removed: 0,
                missing,
                removed_empty: 0,
                elapsed: std::time::Duration::ZERO,
            },
            step_outputs_dirs: vec![],
            warnings: vec![],
            conductor_warnings: vec![],
        }
    }

    /// The same summary, carrying one warning and nothing else out of place.
    fn warned_sync_summary(executed: usize, materialized: usize) -> SyncSummary {
        SyncSummary {
            warnings: vec!["tools require sync before library sync: ffmpeg".to_string()],
            ..sync_summary(executed, materialized, 0, 0, 0)
        }
    }

    /// The materialization phase printer writes its notices and its unwritten
    /// path count through the one diagnostics renderer.
    #[test]
    fn materialization_phase_printer_renders_shared_diagnostics() {
        let summary = MaterializationSyncSummary {
            warnings: vec!["entry fell back to copy".to_string()],
            errors: vec!["materialization left 1 path(s) missing".to_string()],
            ..MaterializationSyncSummary::default()
        };

        assert_eq!(
            render_summary_diagnostics(&summary.warnings, &summary.errors),
            concat!("Δ entry fell back to copy\n", "✗ materialization left 1 path(s) missing\n"),
            "both phase lines must use the shared renderer's shapes: {summary:?}"
        );
    }

    /// A path the run could not produce makes the materialization line an error.
    ///
    /// The icon comes from `materialization_icon`, the function the observer
    /// calls, so a change to that rule is what this assertion sees. Recomputing
    /// the rule here would pass whatever the observer did.
    #[test]
    fn materialization_phase_line_is_an_error_when_a_path_is_missing() {
        let s = MaterializationSyncSummary {
            materialized_paths: 5,
            skipped_paths: 0,
            missing_paths: 3,
            removed_paths: 1,
            removed_empty_dirs: 0,
            ..MaterializationSyncSummary::default()
        };
        let icon = materialization_icon(&s);
        assert_eq!(
            icon,
            StatusIcon::Error,
            "a missing path wrote nothing, so the phase line must not claim success; \
             summary: {s:?}"
        );
        let line = format_result_line(
            icon,
            "materialized",
            &[
                ("paths", &s.materialized_paths as &dyn std::fmt::Display),
                ("missing", &s.missing_paths),
                ("removed", &s.removed_paths),
            ],
            None,
        );
        assert!(line.contains(StatusIcon::Error.glyph()), "line: {line}");
        assert!(line.contains("paths=5"));
        assert!(line.contains("missing=3"));
    }

    /// The counterpart: a run that missed nothing still reports success.
    ///
    /// Without this, an observer that returned `Error` for every materialization
    /// phase would satisfy the test above.
    #[test]
    fn materialization_phase_line_is_a_success_when_no_path_is_missing() {
        let s = MaterializationSyncSummary {
            materialized_paths: 5,
            skipped_paths: 0,
            missing_paths: 0,
            removed_paths: 1,
            removed_empty_dirs: 0,
            ..MaterializationSyncSummary::default()
        };
        assert_eq!(materialization_icon(&s), StatusIcon::Success, "summary: {s:?}");

        let idle = MaterializationSyncSummary::default();
        assert_eq!(materialization_icon(&idle), StatusIcon::NoChange, "summary: {idle:?}");
    }

    /// Entries that were already correct do not make the phase line an error.
    ///
    /// The regression this guards against runs the other way: `skipped_paths`
    /// used to mean an entry the run failed to produce, so keying the icon on
    /// it turned a second run over a correct library red. A skipped entry says
    /// the file was there with the right bytes.
    #[test]
    fn materialization_phase_line_is_not_an_error_when_paths_were_already_correct() {
        let s = MaterializationSyncSummary {
            materialized_paths: 2,
            skipped_paths: 3,
            missing_paths: 0,
            removed_paths: 0,
            removed_empty_dirs: 0,
            ..MaterializationSyncSummary::default()
        };
        assert_eq!(
            materialization_icon(&s),
            StatusIcon::Success,
            "nothing was missing, so the phase must not end red; summary: {s:?}"
        );

        let all_skipped = MaterializationSyncSummary {
            materialized_paths: 0,
            skipped_paths: 3,
            missing_paths: 0,
            removed_paths: 0,
            removed_empty_dirs: 0,
            ..MaterializationSyncSummary::default()
        };
        assert_eq!(
            materialization_icon(&all_skipped),
            StatusIcon::NoChange,
            "a run that changed nothing is not a failure; summary: {all_skipped:?}"
        );
    }

    /// A missing path makes the whole-sync summary an error and marks the run
    /// incomplete, which is what the CLI turns into a non-zero exit.
    #[test]
    fn sync_summary_is_an_error_when_a_path_is_missing() {
        let summary = sync_summary(2, 5, 0, 3, 0);
        assert_eq!(sync_summary_icon(&summary), StatusIcon::Error, "summary: {summary:?}");
        assert!(
            sync_summary_is_incomplete(&summary),
            "the exit status reads this predicate, so a missing path must set it; \
             summary: {summary:?}"
        );
        assert_eq!(sync_outcome(&summary), SyncOutcome::Error, "summary: {summary:?}");
    }

    /// A run whose entries were all already correct is clean, not a warning.
    ///
    /// This is the second direction worth covering. The rule used to treat any
    /// skip as damage, which would make a correctly synced library the worst
    /// case a caller could run.
    #[test]
    fn sync_summary_is_clean_when_every_entry_was_already_correct() {
        let summary = sync_summary(2, 5, 3, 0, 0);
        assert_eq!(
            sync_summary_icon(&summary),
            StatusIcon::Success,
            "a skipped entry matched its recorded hash and length; summary: {summary:?}"
        );
        assert!(
            !sync_summary_is_incomplete(&summary),
            "a skip leaves the library complete; summary: {summary:?}"
        );
        assert_eq!(sync_outcome(&summary), SyncOutcome::Clean, "summary: {summary:?}");
    }

    /// A second run that changed nothing is clean, and says it changed nothing.
    #[test]
    fn sync_summary_reports_no_change_when_nothing_happened() {
        let summary = sync_summary(0, 0, 3, 0, 0);
        assert_eq!(sync_summary_icon(&summary), StatusIcon::NoChange, "summary: {summary:?}");
        assert_eq!(sync_outcome(&summary), SyncOutcome::Clean, "summary: {summary:?}");
    }

    /// A failed workflow step is an error, not a warning.
    ///
    /// The old rule kept it a warning because the paths the step owns may still
    /// have materialized. They materialize from what the step was to produce,
    /// so a step that failed and outputs that materialized cannot both describe
    /// the same media.
    #[test]
    fn sync_summary_is_an_error_when_a_workflow_step_failed() {
        let summary = sync_summary(2, 5, 0, 0, 1);
        assert_eq!(
            sync_summary_icon(&summary),
            StatusIcon::Error,
            "the media the failed step was to produce is not on disk; summary: {summary:?}"
        );
        assert!(
            sync_summary_is_incomplete(&summary),
            "the same rule feeds the exit status, so a failed step must set it; \
             summary: {summary:?}"
        );
    }

    /// Builds a service whose one import step names a blob the store cannot
    /// answer for. Both the summary-warning and phase-error tests read it, so
    /// the failing setup has one definition.
    async fn service_with_failed_import() -> (
        mediapm::MediaPmService<mediapm_cas::FileSystemCas>,
        mediapm_utils::temp::ManagedTempDir,
        mediapm_utils::temp::ManagedTempDir,
    ) {
        let (mut service, root, cache) = service_with_cache(MediaRuntimeStorage::default())
            .await
            .expect("a service with a hermetic cache root");
        let uri = Url::parse("local:failed-step-diagnostics").expect("a local media uri");
        let media_id = media_id_from_uri(&uri);
        let source = MediaSourceSpec {
            identifiers: mediapm_utils::value::Raw::Stated(
                mediapm::config::MediaIdentifiers::default(),
            ),
            steps: mediapm_utils::Value::Raw::Stated(vec![MediaStep {
                tool: MediaStepTool::Import,
                input_variants: mediapm_utils::Value::Raw::Stated(Vec::new()),
                output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                    "primary".to_string(),
                    OutputVariantValue::YtDlp(YtDlpOutputVariantConfig::default()),
                )])),
                options: mediapm_utils::Value::Raw::Stated(BTreeMap::from([
                    ("kind".to_string(), TransformInputValue::String("cas_hash".to_string())),
                    ("hash".to_string(), TransformInputValue::String("x".to_string())),
                ])),
            }]),
            ..MediaSourceSpec::default()
        };
        service
            .add_media_source(&source, media_id, &uri, None, None)
            .expect("the failing source is saved");
        (service, root, cache)
    }

    /// A failed workflow aborts sync before materialization and reports the
    /// root failure. The observer still gets the workflow phase, but no
    /// materialization phase is recorded and no target path is written.
    #[tokio::test]
    async fn regression_failed_steps_abort_sync_before_materialization() {
        let (mut service, _root, _cache) = service_with_failed_import().await;
        let reports = Arc::new(Mutex::new(Vec::new()));
        let options = SyncLibraryOptions {
            observer: Some(Arc::new(RecordingObserver::new(reports.clone()))),
            ..SyncLibraryOptions::default()
        };
        let overrides =
            SyncProgressOverrides { terminal: Some(test_progress_terminal()), no_progress: false };

        let hierarchy_root = service.paths().hierarchy_root_dir.clone();
        let mut before: Vec<String> = if hierarchy_root.exists() {
            std::fs::read_dir(&hierarchy_root)
                .expect("read hierarchy root")
                .map(|entry| entry.expect("entry").file_name().to_string_lossy().into_owned())
                .collect()
        } else {
            Vec::new()
        };
        before.sort();

        let err = Box::pin(service.sync_library_with_progress_overrides(options, overrides))
            .await
            .expect_err("a failed workflow must abort sync before materialization");

        let message = err.to_string();
        assert!(
            message.contains("1.1/import/primary/ingest"),
            "the error must name the failing step id: {message}"
        );
        assert!(message.contains('x'), "the error must carry the underlying error: {message}");

        let (has_materialization, collected_debug) = {
            let collected = reports.lock().unwrap();
            let has_materialization =
                collected.iter().any(|r| matches!(r, SyncPhaseReport::Materialization(_)));
            (has_materialization, format!("{collected:?}"))
        };
        assert!(
            !has_materialization,
            "no Materialization phase report must be recorded: {collected_debug}"
        );

        let mut after: Vec<String> = if hierarchy_root.exists() {
            std::fs::read_dir(&hierarchy_root)
                .expect("read hierarchy root")
                .map(|entry| entry.expect("entry").file_name().to_string_lossy().into_owned())
                .collect()
        } else {
            Vec::new()
        };
        after.sort();
        let mut new_entries: Vec<String> =
            after.iter().filter(|entry| !before.contains(entry)).cloned().collect();
        // Sync may write/rewrite the conductor config documents before the
        // workflow-failure abort; those are not materialized target paths.
        // Service ensure also creates the configured user-config dir.
        new_entries.retain(|name| {
            name != "mediapm.conductor.generated.ncl"
                && name != "mediapm.conductor.ncl"
                && name != "user-config"
        });
        assert!(
            new_entries.is_empty(),
            "no target path must be written when the workflow failed: {}: new entries {new_entries:?}",
            hierarchy_root.display()
        );

        service.shutdown().await.expect("service shutdown");
    }

    /// The workflow phase report still reaches the observer before the failed
    /// workflow aborts sync.
    #[tokio::test]
    async fn regression_failed_steps_reach_the_observer_phase() {
        let (mut service, _root, _cache) = service_with_failed_import().await;
        let reports = Arc::new(Mutex::new(Vec::new()));
        let options = SyncLibraryOptions {
            observer: Some(Arc::new(RecordingObserver::new(reports.clone()))),
            ..SyncLibraryOptions::default()
        };
        let overrides =
            SyncProgressOverrides { terminal: Some(test_progress_terminal()), no_progress: false };

        let err = Box::pin(service.sync_library_with_progress_overrides(options, overrides))
            .await
            .expect_err("a failed workflow must abort sync");

        let message = err.to_string();
        assert!(
            message.contains("1.1/import/primary/ingest"),
            "the error must name the failing step: {message}"
        );

        let workflow = {
            let collected = reports.lock().unwrap();
            collected
                .iter()
                .find_map(|report| match report {
                    SyncPhaseReport::Workflow(s) => Some(s.clone()),
                    _ => None,
                })
                .expect("the workflow phase report must reach the observer before the abort")
        };
        assert_eq!(workflow.failed_steps, 1, "phase: {workflow:?}");
        assert_eq!(workflow.errors.len(), 1, "phase: {workflow:?}");
        assert!(
            workflow.errors[0].contains("1.1/import/primary/ingest' failed:"),
            "the phase error must name the step: {:?}",
            workflow.errors
        );

        service.shutdown().await.expect("service shutdown");
    }

    /// The summary renders each failed-step warning on its own line.
    ///
    /// The detail is already structured by the time it reaches the summary, so
    /// the renderer has to keep the workflow, step id and error together
    /// instead of replacing them with a count.
    #[test]
    fn sync_summary_prints_each_failed_step_detail() {
        let detail = "workflow 'mediapm.media.youtube.dQw4w9WgXcQ' step '3.1/ffmpeg/media/transcode' \
                      failed: executable exited with status 1";
        let summary =
            SyncSummary { warnings: vec![detail.to_owned()], ..sync_summary(1, 0, 0, 0, 1) };

        let rendered = render_sync_summary(&summary);

        assert!(
            rendered.contains(&format!("Δ {detail}")),
            "the renderer must keep one warning per failed step: {rendered}"
        );
    }

    /// A warning-only run is a warning, and stays out of the error band.
    #[test]
    fn sync_summary_is_a_warning_when_the_run_only_warned() {
        let summary = warned_sync_summary(2, 5);
        assert_eq!(sync_summary_icon(&summary), StatusIcon::Warning, "summary: {summary:?}");
        assert!(
            !sync_summary_is_incomplete(&summary),
            "a warning is not a missing entry; summary: {summary:?}"
        );
        assert_eq!(sync_outcome(&summary), SyncOutcome::Warning, "summary: {summary:?}");
    }

    /// Both errors outrank a warning.
    ///
    /// A run can carry all three at once, and the caller has to act on the
    /// missing entries first.
    #[test]
    fn sync_summary_error_outranks_warning_and_skips() {
        let summary = SyncSummary {
            workflow: mediapm::WorkflowStep { executed: 2, failed: 1, ..Default::default() },
            materialize: mediapm::MaterializeStep {
                paths: 5,
                skipped: 2,
                missing: 1,
                ..Default::default()
            },
            ..warned_sync_summary(2, 5)
        };
        assert_eq!(sync_summary_icon(&summary), StatusIcon::Error, "summary: {summary:?}");
    }

    /// The rule stops there: a run with nothing wrong keeps the icon its counts
    /// give it, whether or not it did any work.
    #[test]
    fn sync_summary_icon_without_a_missing_path_or_failed_step() {
        let clean = sync_summary(2, 5, 0, 0, 0);
        assert_eq!(sync_summary_icon(&clean), StatusIcon::Success, "summary: {clean:?}");
        assert!(!sync_summary_is_incomplete(&clean), "summary: {clean:?}");

        let quiet = sync_summary(0, 0, 0, 0, 0);
        assert_eq!(sync_summary_icon(&quiet), StatusIcon::NoChange, "summary: {quiet:?}");

        // A prune-only pass did work (its tools line is `✓`), so the whole-run
        // icon must agree rather than read the tools buckets as a no-op.
        let pruned = SyncSummary {
            tools: mediapm::ToolsStep { pruned: 1, ..mediapm::ToolsStep::default() },
            ..sync_summary(0, 0, 0, 0, 0)
        };
        assert_eq!(
            sync_summary_icon(&pruned),
            StatusIcon::Success,
            "pruning retired an entry, which is work; summary: {pruned:?}"
        );
    }

    /// A warning the tool phase produced on its own makes the run a warning.
    ///
    /// The tool phase reports its own notices — a fetch chain a later candidate
    /// served, a payload directory its prune sweep could not remove — in
    /// [`ToolsSyncSummary::warnings`]. They are the run's notices too:
    /// [`sync_outcome`] reads `SyncSummary::warnings` alone, so a run whose only
    /// notice came from that phase has to carry it into the summary's list and
    /// not only into the phase bar's ending.
    #[tokio::test]
    async fn sync_summary_carries_a_tool_phase_warning() {
        let (mut service, _root, _cache) = service_with_cache(MediaRuntimeStorage::default())
            .await
            .expect("a service with a hermetic cache root");
        let paths = service.resolve_effective_paths().expect("effective paths");

        // The prune sweep removes every tool payload directory no active tool
        // claims and reports the ones it cannot remove. This directory carries no
        // `lock` file, so the sweep's probe cannot open one and the entry is a
        // removal it has to report rather than one it can perform. The workspace
        // desires no tools, so this notice is the run's only one.
        std::fs::create_dir_all(paths.tools_dir.join("stale-tool-payload"))
            .expect("an entry directory without its lock file");

        let summary = Box::pin(sync_library_with_test_terminal(&mut service))
            .await
            .expect("a sync over a workspace with nothing to materialize");

        assert_eq!(
            summary.warnings.len(),
            1,
            "the tool phase's only notice has to reach the summary's list: {summary:?}"
        );
        assert!(
            summary.warnings[0].contains("could not remove the tool payload directory"),
            "the notice names the directory the sweep could not remove; warnings: {:?}",
            summary.warnings
        );
        assert_eq!(
            sync_outcome(&summary),
            SyncOutcome::Warning,
            "a run that only warned is a warning, whichever phase warned; summary: {summary:?}"
        );
        assert_eq!(
            sync_summary_icon(&summary),
            StatusIcon::Warning,
            "the summary line has to end the way the run did; summary: {summary:?}"
        );
        assert!(
            !sync_summary_is_incomplete(&summary),
            "a warning is not a missing entry, so the run stays out of the error band; \
             summary: {summary:?}"
        );
        service.shutdown().await.expect("service shutdown");
    }

    /// A workflow failure aborts before the summary is printed, so the error
    /// has to carry the notices the summary would have rendered.
    ///
    /// The observer is silent on purpose and the CLI prints the summary only on
    /// `Ok`. Without carrying `warnings` into the error, a tool-phase notice
    /// vanishes exactly when a later workflow step fails, which is the run a
    /// reader most needs it for.
    #[tokio::test]
    async fn a_workflow_failure_keeps_the_tool_phase_warning() {
        let (mut service, _root, _cache) = service_with_failed_import().await;
        let paths = service.resolve_effective_paths().expect("effective paths");
        std::fs::create_dir_all(paths.tools_dir.join("stale-tool-payload"))
            .expect("an entry directory without its lock file");

        let error = Box::pin(sync_library_with_test_terminal(&mut service))
            .await
            .expect_err("a failed workflow must abort sync");

        let message = error.to_string();
        assert!(
            message.contains("could not remove the tool payload directory"),
            "the abort error must carry the tool-phase notice the summary would have printed: \
             {message}"
        );
        service.shutdown().await.expect("service shutdown");
    }

    /// `RecordingObserver` collects phases in order.
    #[test]
    fn recording_observer_collects_phases() {
        let reports = Arc::new(Mutex::new(Vec::new()));
        let obs = RecordingObserver::new(reports.clone());

        obs.on_phase(SyncPhaseReport::Tools(ToolsSyncSummary {
            added_tools: 1,
            updated_tools: 0,
            pruned_tools: 0,
            removed_tools: 0,
            unchanged_tools: 0,
            failed_tools: 0,
            notices: Vec::new(),
            warnings: vec![],
            elapsed: std::time::Duration::from_secs(0),
        }));
        obs.on_phase(SyncPhaseReport::Workflow(WorkflowSyncSummary {
            executed_steps: 2,
            cached_steps: 0,
            failed_steps: 0,
            ..WorkflowSyncSummary::default()
        }));
        obs.on_phase(SyncPhaseReport::Materialization(MaterializationSyncSummary {
            materialized_paths: 3,
            skipped_paths: 0,
            missing_paths: 0,
            removed_paths: 0,
            removed_empty_dirs: 0,
            ..MaterializationSyncSummary::default()
        }));

        let collected = reports.lock().unwrap();
        assert_eq!(collected.len(), 3);
        assert!(matches!(collected[0], SyncPhaseReport::Tools(_)));
        assert!(matches!(collected[1], SyncPhaseReport::Workflow(_)));
        assert!(matches!(collected[2], SyncPhaseReport::Materialization(_)));
    }

    /// `SyncLibraryOptions::default()` preserves pre-change behavior.
    #[test]
    fn sync_library_options_default() {
        let opts = SyncLibraryOptions::default();
        assert!(opts.recheck_override.is_none());
        assert!(!opts.no_progress);
        assert!(opts.observer.is_none());
    }

    /// `StatusIcon` variants produce distinct glyphs.
    #[test]
    fn status_icon_glyphs_distinct() {
        let mut buf = String::new();
        for icon in
            [StatusIcon::Success, StatusIcon::NoChange, StatusIcon::Warning, StatusIcon::Error]
        {
            let line = format_result_line(icon, "test", &[], None);
            buf.push_str(&line);
            buf.push('\n');
        }
        assert!(buf.contains("✓"));
        assert!(buf.contains("–"));
        assert!(buf.contains("Δ"));
        assert!(buf.contains("✗"));
    }
}

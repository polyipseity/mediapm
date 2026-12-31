//! Integration tests for the one-terminal-per-sync contract.
//!
//! A library sync owns exactly one [`ProgressTerminal`] and every phase — tool
//! sync, workflow execution, materialization — renders through a screen derived
//! from it (spec S1). The seam these tests use,
//! [`MediaPmService::sync_library_with_progress_overrides`], exists because
//! `indicatif` is a dev-dependency of this crate: production code cannot build a
//! `MultiProgress`, so handing the service a terminal is the only way to
//! observe the frames it draws.

mod tests {
    use std::sync::{Arc, Mutex};

    use bytes::Bytes;
    use indicatif::{InMemoryTerm, TermLike};
    use mediapm::{
        HierarchyNode, HierarchyNodeKind, HierarchyPath, MediaPmService, MediaRuntimeStorage,
        PlaylistFormat, SanitizeNamesConfig, SyncLibraryOptions, SyncPhaseObserver,
        SyncPhaseReport, SyncProgressOverrides, load_mediapm_document, media_id_from_uri,
        save_mediapm_document,
    };
    use mediapm_utils::progress::{DimensionSource, ProgressTerminal, TestDimensionSource};
    use url::Url;

    use crate::common::{seed_cas, service_with_cache};
    use crate::int::sync_idempotency_double_run::import_source_spec;

    /// Terminal height of the injected terminal, in rows.
    const ROWS: u16 = 24;
    /// Terminal width of the injected terminal, in columns.
    const COLS: u16 = 80;

    /// Records the injected terminal's grid as it stands when a phase reports.
    ///
    /// The snapshot has to be taken from inside the phase callback: the service
    /// fires it after that phase's screen has been joined, and a later phase's
    /// frame would otherwise overwrite — and, with `InMemoryTerm`'s zero
    /// scrollback, scroll away — the frame this assertion needs to see.
    struct PhaseGridObserver {
        /// The injected terminal's grid, shared with the test body.
        term: InMemoryTerm,
        /// `(phase name, grid at that phase)`, in report order.
        grids: Arc<Mutex<Vec<(&'static str, String)>>>,
    }

    impl SyncPhaseObserver for PhaseGridObserver {
        fn on_phase(&self, report: SyncPhaseReport) {
            let name = match report {
                SyncPhaseReport::Tools(_) => "tools",
                SyncPhaseReport::Workflow(_) => "workflow",
                SyncPhaseReport::Materialization(_) => "materialization",
            };
            self.grids.lock().expect("grid lock").push((name, self.term.contents()));
        }
    }

    /// Every phase of a library sync renders into the one terminal the caller
    /// injected — including the tool phase, which is the phase that used to
    /// build a terminal of its own behind the caller's back.
    ///
    /// Non-vacuous: the tool phase's grid must be non-empty before its label is
    /// asserted, so "the phase drew nothing here" cannot satisfy "the phase drew
    /// here". A sync that builds a second, private terminal for the tool phase
    /// leaves this grid empty at the tools report while the workflow and
    /// materialization reports still fill it.
    ///
    /// The workflow and materialization grids also have to stay clear of
    /// `[wf]` and `[mat]`. An overall bar names what it is, so a phase tag
    /// beside that name only restates it.
    #[tokio::test]
    async fn sync_runs_every_phase_through_one_terminal() {
        let (mut service, _root, _cache) =
            service_with_cache(MediaRuntimeStorage::default()).await.expect("service");

        let term = InMemoryTerm::new(ROWS, COLS);
        let dims = Arc::new(TestDimensionSource::new((ROWS, COLS)));
        let terminal = ProgressTerminal::builder()
            .with_term_like(Box::new(term.clone()))
            .with_dim_source(Arc::clone(&dims) as Arc<dyn DimensionSource>)
            .with_pre_roll_capture(Box::new(InMemoryTerm::new(ROWS, COLS)))
            .with_ticker_enabled(false)
            .capacity(ROWS as usize)
            .build();

        let grids = Arc::new(Mutex::new(Vec::new()));
        let options = SyncLibraryOptions {
            observer: Some(Arc::new(PhaseGridObserver {
                term: term.clone(),
                grids: Arc::clone(&grids),
            })),
            ..Default::default()
        };

        Box::pin(service.sync_library_with_progress_overrides(
            options,
            SyncProgressOverrides { terminal: Some(terminal), no_progress: false },
        ))
        .await
        .expect("library sync");

        let grids = grids.lock().expect("grid lock").clone();
        let names: Vec<&str> = grids.iter().map(|(name, _)| *name).collect();
        assert_eq!(
            names,
            vec!["tools", "workflow", "materialization"],
            "every phase must report exactly once, in order"
        );

        let (_, tools_grid) = &grids[0];
        assert!(
            !tools_grid.trim().is_empty(),
            "the tool phase drew nothing into the injected terminal, so it rendered somewhere else"
        );
        assert!(
            tools_grid.lines().any(|line| line.contains('█') || line.contains('░')),
            "no progress bar reached the injected terminal during the tool phase:\n{tools_grid}"
        );

        // This fixture declares no managed media workflow, so the workflow
        // phase creates and joins no screen at all (a screen per workflow run,
        // none when there is nothing to run). The phase tag check still holds:
        // nothing may name `[wf]` even when the phase drew no row.
        let (_, workflow_grid) = &grids[1];
        assert!(
            !workflow_grid.contains("[wf]"),
            "the workflow phase tag is back. It returns if the overall seed regains its \
             `[wf]`, or if a worker slot regains its `[wf]`, so neither half of the \
             screen may name the phase:\n{workflow_grid}"
        );
        assert!(
            !workflow_grid.contains("running workflows"),
            "the empty workflow phase must open no screen, so no overall row may appear:\n{workflow_grid}"
        );

        let (_, materialization_grid) = &grids[2];
        assert!(
            materialization_grid.contains("materializing"),
            "the materialization phase drew no overall bar into the injected terminal:\n{materialization_grid}"
        );
        assert!(
            !materialization_grid.contains("[mat]"),
            "the materialization phase tag is back on the overall row. It returns if that \
             row's `MaterializationBarLabel` sets `phase`, or if a per-entry row does; \
             only the per-entry rows may name a phase:\n{materialization_grid}"
        );
        service.shutdown().await.expect("service shutdown");
    }

    /// A [`TermLike`] that keeps every line written to a wrapped
    /// [`InMemoryTerm`] grid.
    ///
    /// The grid itself has no scrollback, so a later screen's frame can push an
    /// earlier one out of view; recording the writes keeps every committed
    /// frame readable, which is what lets the multi-workflow test count the
    /// screens a phase opened instead of only the last one it drew.
    #[derive(Clone, Debug)]
    struct RecordingTerm {
        /// The grid the writes land in.
        grid: InMemoryTerm,
        /// Every line written, in write order.
        writes: Arc<Mutex<Vec<String>>>,
    }

    impl RecordingTerm {
        /// A `rows x cols` recorder.
        fn new(rows: u16, cols: u16) -> Self {
            Self { grid: InMemoryTerm::new(rows, cols), writes: Arc::new(Mutex::new(Vec::new())) }
        }

        /// The lines written so far.
        fn writes(&self) -> Vec<String> {
            self.writes.lock().expect("writes lock").clone()
        }
    }

    impl TermLike for RecordingTerm {
        fn width(&self) -> u16 {
            self.grid.width()
        }
        fn height(&self) -> u16 {
            self.grid.height()
        }
        fn move_cursor_up(&self, n: usize) -> std::io::Result<()> {
            self.grid.move_cursor_up(n)
        }
        fn move_cursor_down(&self, n: usize) -> std::io::Result<()> {
            self.grid.move_cursor_down(n)
        }
        fn move_cursor_right(&self, n: usize) -> std::io::Result<()> {
            self.grid.move_cursor_right(n)
        }
        fn move_cursor_left(&self, n: usize) -> std::io::Result<()> {
            self.grid.move_cursor_left(n)
        }
        fn write_line(&self, s: &str) -> std::io::Result<()> {
            self.writes.lock().expect("writes lock").push(s.to_string());
            self.grid.write_line(s)
        }
        fn write_str(&self, s: &str) -> std::io::Result<()> {
            self.writes.lock().expect("writes lock").push(s.to_string());
            self.grid.write_str(s)
        }
        fn clear_line(&self) -> std::io::Result<()> {
            self.grid.clear_line()
        }
        fn flush(&self) -> std::io::Result<()> {
            self.grid.flush()
        }
    }

    /// Adds two one-step import media, each bound to its own hierarchy path, so
    /// the sync has two managed workflows to run.
    async fn seed_two_import_media(service: &mut MediaPmService<mediapm_cas::FileSystemCas>) {
        for (uri, hierarchy_path) in [
            ("local:two-workflow-one", "two_workflow_one"),
            ("local:two-workflow-two", "two_workflow_two"),
        ] {
            let uri = Url::parse(uri).expect("source URI must parse");
            let hash = seed_cas(
                service,
                Bytes::copy_from_slice(b"two workflow probe payload"),
                "two workflow payload",
            )
            .await
            .expect("seed the import payload");
            service
                .add_media_source(
                    &import_source_spec(&hash.to_string()),
                    media_id_from_uri(&uri),
                    &uri,
                    None,
                    None,
                )
                .expect("add the import source");

            let paths = service.paths().clone();
            let mut document = load_mediapm_document(&paths.mediapm_ncl).expect("load document");
            document.hierarchy_list_mut().push(HierarchyNode {
                path: mediapm_utils::Value::Raw::Stated(HierarchyPath::simple(hierarchy_path)),
                kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Media),
                id: mediapm_utils::Value::Raw::Missing,
                media_id: mediapm_utils::Value::Raw::Stated(media_id_from_uri(&uri)),
                variant: mediapm_utils::Value::Raw::Stated("primary".to_string()),
                variants: mediapm_utils::Value::Raw::Stated(Vec::new()),
                rename_files: mediapm_utils::Value::Raw::Stated(Vec::new()),
                format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
                ids: mediapm_utils::Value::Raw::Stated(Vec::new()),
                sanitize_names: mediapm_utils::Value::Raw::Stated(SanitizeNamesConfig::Default),
                children: mediapm_utils::Value::Raw::Stated(Vec::new()),
            });
            save_mediapm_document(&paths.mediapm_ncl, &document).expect("save document");
        }
    }

    /// Two managed workflows in one sync each open and join their own workflow
    /// screen.
    ///
    /// A screen commits exactly one overall row when it is joined, so two rows
    /// naming the workflow phase prove two screens were opened in turn. A
    /// single screen reused across both runs would commit one row, and its
    /// second run would start from the first run's finished status and
    /// position instead of a fresh Active bar at zero.
    #[tokio::test]
    async fn two_managed_workflows_each_get_their_own_screen() {
        let (mut service, _root, _cache) =
            service_with_cache(MediaRuntimeStorage::default()).await.expect("service");
        seed_two_import_media(&mut service).await;

        let recording = RecordingTerm::new(ROWS, COLS);
        let terminal = ProgressTerminal::builder()
            .with_term_like(Box::new(recording.clone()))
            .with_dim_source(Arc::new(TestDimensionSource::new((ROWS, COLS))))
            .with_pre_roll_capture(Box::new(InMemoryTerm::new(ROWS, COLS)))
            .with_ticker_enabled(false)
            .capacity(ROWS as usize)
            .build();

        Box::pin(service.sync_library_with_progress_overrides(
            SyncLibraryOptions::default(),
            SyncProgressOverrides { terminal: Some(terminal), no_progress: false },
        ))
        .await
        .expect("library sync");

        let writes = recording.writes();
        let workflow_rows: Vec<&str> = writes
            .iter()
            .filter(|line| line.contains("running workflows"))
            .map(String::as_str)
            .collect();
        assert_eq!(
            workflow_rows.len(),
            2,
            "each managed workflow must open and join its own screen, but the workflow overall \
             row was committed {} time(s):\n{}",
            workflow_rows.len(),
            workflow_rows.join("\n")
        );
        service.shutdown().await.expect("service shutdown");
    }
}

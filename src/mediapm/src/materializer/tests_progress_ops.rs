//! The progress ops one `sync_hierarchy` run records, and the terminal markers it installs.

use crate::config::hierarchy_types::{
    HierarchyNode, HierarchyNodeKind, HierarchyPath, PlaylistFormat,
};
use crate::config::source_types::{MediaStep, MediaStepTool};
use crate::config::{GenericOutputVariantConfig, OutputVariantValue};
use mediapm_utils::progress::recording::{
    ProgressOp, RecordingProgressTracker, RecordingTrackedHandle,
};
use mediapm_utils::progress::{
    BarLabelTruncation, BarStyle, PrefixComponents, SuffixComponents, TrackSnapshot,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use super::tests_common::{
    finish_of_bar_opened_as, open_hierarchy_cas, resolvable_media_document, run_sync,
    single_media_document,
};

use super::*;

/// Injected [`RecordingProgressTracker`] with overall bar produces only the
/// overall `AddBar`, the cleared placeholder total, and its green finish when
/// hierarchy is empty (early return before any per-entry progress bar work).
#[tokio::test]
async fn sync_hierarchy_with_empty_hierarchy_no_progress_ops() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());

    // Create a CAS at the runtime store path (needed for the CAS parameter,
    // though it's unused in the empty-hierarchy fast path).
    let cas_root = paths.runtime_root.join("store");
    tokio::fs::create_dir_all(&cas_root).await.unwrap();
    let cas = FileSystemCas::open(&cas_root).await.unwrap();

    let document = MediaPmDocument::default();
    let mut state = MediaPmState::default();
    let conductor_state = ConductorState::new_empty();
    let generated_doc = NickelDocument::default();

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let result = sync_hierarchy(
        &paths,
        &document,
        &mut state,
        &cas,
        &conductor_state,
        &generated_doc,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall)),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await;

    assert!(result.is_ok());
    let ops = recording.ops();
    // Only the overall bar AddBar from with_overall(), the cleared placeholder
    // total, and its finish: the early return skips set_prefix_components, but
    // the caller's overall row must not stay Active on a successful run.
    assert_eq!(
        ops,
        vec![
            ProgressOp::AddBar { total: 1, label: "materializing".into() },
            // An empty hierarchy declares no file, so the caller's placeholder
            // total is cleared before the green finish.
            ProgressOp::SetTotal { total: 0 },
            ProgressOp::FinishSuccess,
        ],
        "empty hierarchy should produce only the overall AddBar and its finish, got {ops:?}",
    );
}

/// A single media entry with no CAS content emits the full error sequence:
/// overall bar, the entry row's identity installs, the red `[F]` marker and
/// `FinishError` with the retraction of the file it declared, then the overall
/// `FinishError`.
///
/// The order is deterministic because the single spawned task completes
/// (advance and `entry_bar` ops) before the overall bar is finished.
#[tokio::test]
async fn sync_hierarchy_with_single_media_produces_progress_ops() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());

    let cas_root = paths.runtime_root.join("store");
    tokio::fs::create_dir_all(&cas_root).await.unwrap();
    let cas = FileSystemCas::open(&cas_root).await.unwrap();

    let document = MediaPmDocument {
        media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
            "src1".into(),
            MediaSourceSpec {
                steps: mediapm_utils::Value::Raw::Stated(vec![MediaStep {
                    tool: MediaStepTool::Import,
                    input_variants: mediapm_utils::Value::Raw::Stated(vec![]),
                    output_variants: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                        "default".into(),
                        OutputVariantValue::Generic(GenericOutputVariantConfig {
                            kind: "primary".to_string(),
                            ..Default::default()
                        }),
                    )])),
                    options: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
                }]),
                ..MediaSourceSpec::default()
            },
        )])),
        hierarchy: mediapm_utils::Value::Raw::Stated(vec![HierarchyNode {
            path: mediapm_utils::Value::Raw::Stated(HierarchyPath::simple("test_file")),
            kind: mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::Media),
            id: mediapm_utils::Value::Raw::Missing,
            media_id: mediapm_utils::Value::Raw::Stated("src1".into()),
            variant: mediapm_utils::Value::Raw::Stated("default".into()),
            variants: mediapm_utils::Value::Raw::Stated(vec![]),
            rename_files: mediapm_utils::Value::Raw::Stated(vec![]),
            format: mediapm_utils::Value::Raw::Stated(PlaylistFormat::M3u8),
            ids: mediapm_utils::Value::Raw::Stated(vec![]),
            sanitize_names: mediapm_utils::Value::Raw::Stated(
                crate::config::SanitizeNamesConfig::Default,
            ),
            children: mediapm_utils::Value::Raw::Stated(vec![]),
        }]),
        ..MediaPmDocument::default()
    };
    let mut state = MediaPmState::default();
    let conductor_state = ConductorState::new_empty();
    let generated_doc = NickelDocument::default();

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let result = sync_hierarchy(
        &paths,
        &document,
        &mut state,
        &cas,
        &conductor_state,
        &generated_doc,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall)),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await;

    assert!(result.is_err(), "no CAS content is an error: {result:?}");
    let ops = recording.ops();
    // Exact op sequence: overall bar (AddBar from with_overall, then
    // SetTruncation from sync_hierarchy), the entry row's identity, the
    // advance and red [F] marker with FinishError, and the overall row's own
    // advance and error finish. The overall total is declared by the entry row
    // when it opens, so SetTotal follows the overall row's own setup.
    assert_eq!(
        ops,
        vec![
            // Overall bar created by with_overall().
            ProgressOp::AddBar { total: 1, label: "materializing".into() },
            ProgressOp::SetTruncation { prefix: "materializing".into(), suffix: String::new() },
            // The phase declares live work (Task 6 opt-in).
            ProgressOp::SetAnimating { animating: true },
            // The entry row declares its one file to the overall tally.
            ProgressOp::SetTotal { total: 1 },
            // Per-entry bar: created on the variant the selector resolved,
            // since the selector resolves before the row opens.
            ProgressOp::AddBar { total: 1, label: "default".into() },
            // The entry bar declares live work (Task 6 opt-in).
            ProgressOp::SetAnimating { animating: true },
            ProgressOp::SetTruncation {
                prefix: "src1 [default]".into(),
                suffix: "test_file".into(),
            },
            // Failed: no advance, because the file never landed. The red
            // `[F]` marker, then the finish whose release retracts the file's
            // declaration.
            ProgressOp::SetTruncation {
                prefix: "\x1b[31m[F]\x1b[0m src1 [default]".into(),
                suffix: "test_file".into(),
            },
            ProgressOp::SetTotal { total: 0 },
            ProgressOp::FinishError,
            // The overall row's matching error finish.
            ProgressOp::FinishError,
        ],
        "\nops mismatch — expected the overall bar plus the failed entry row",
    );
}

/// A media entry that fails after its row opened still finishes that row.
///
/// The failure is a read of a resolved hash the store does not hold: it
/// returns through `?` from inside the arm, not through the arm's finish.
/// The row must report a terminal state anyway, or the screen join discards a
/// live row and a reader sees an animating entry beside a failed run.
#[tokio::test]
async fn a_media_entry_failing_after_its_row_opens_finishes_the_row() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;
    let absent = Hash::from_content(b"a-variant-nobody-stored");
    let document = resolvable_media_document(&absent.to_string());

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let result = sync_hierarchy(
        &paths,
        &document,
        &mut MediaPmState::default(),
        &cas,
        &ConductorState::new_empty(),
        &NickelDocument::default(),
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall)),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await;

    assert!(result.is_err(), "a resolved hash with no bytes must fail the run: {result:?}");
    assert_eq!(
        finish_of_bar_opened_as(&recording, "song"),
        Some(ProgressOp::FinishError),
        "the entry row opened for the failed entry must end with a terminal error; got {ops:?}",
        ops = recording.recorded(),
    );
}

/// The label installed immediately before a failed finish carries `[F]`.
///
/// `finish_error` on its own only changes the bar's colour, and the
/// materialization label has no marker, so a failed entry and a notice
/// used to be indistinguishable in the text. The marker sits on the row's
/// identity, so it adds a fact to what the row already shows.
#[tokio::test]
async fn sync_hierarchy_marks_a_failed_entry_error() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;

    let document = single_media_document("src1", HierarchyPath::simple("test_file"));
    let mut state = MediaPmState::default();
    let conductor_state = ConductorState::new_empty();
    let generated_doc = NickelDocument::default();

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    sync_hierarchy(
        &paths,
        &document,
        &mut state,
        &cas,
        &conductor_state,
        &generated_doc,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall)),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await
    .expect_err("a media entry with no content hash fails the run");

    let ops = recording.ops();
    let marker = ops
        .iter()
        .position(|op| {
            matches!(
                op,
                ProgressOp::SetTruncation { prefix, .. }
                    if prefix == "\x1b[31m[F]\x1b[0m src1 [default]"
            )
        })
        .expect("a media entry with no content hash installs a red [F] marker");
    let finish = ops
        .iter()
        .position(|op| matches!(op, ProgressOp::FinishError))
        .expect("a media entry with no content hash finishes as an error");
    assert!(marker < finish, "the [F] marker is installed before the error finish: {ops:?}");
    assert_eq!(
        ops.get(finish - 1),
        Some(&ProgressOp::SetTotal { total: 0 }),
        "the failed row hands its declared file back before finishing: {ops:?}",
    );
    assert!(
        !ops[marker + 1..finish].iter().any(|op| matches!(op, ProgressOp::SetTruncation { .. })),
        "no later label replaces the [F] marker before the finish: {ops:?}",
    );
}

/// A skipped entry finishes without a warning or an error.
///
/// A skip is neither: the recorded hash is the one the run resolved and the
/// length matches the object that hash names, so the run wrote nothing and owes
/// no marker. The first run writes the entry and the second finds it already
/// correct, which is the difference between `skipped_paths` and
/// `materialized_paths` rather than a matter of naming.
#[tokio::test]
async fn sync_hierarchy_marks_nothing_on_a_skipped_entry() {
    let workspace = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(workspace.path());
    let cas = open_hierarchy_cas(&paths).await;
    let payload = b"an entry the second run finds already written";
    let hash = cas.put(bytes::Bytes::from_static(payload)).await.unwrap();
    let document = resolvable_media_document(&hash.to_string());
    let mut state = MediaPmState::default();

    let first = run_sync(&paths, &document, &mut state, &cas, None, None).await;
    assert_eq!(
        (first.materialized_paths, first.skipped_paths, first.missing_paths),
        (1, 0, 0),
        "the first run has nothing recorded, so it must write the entry: {first:?}",
    );

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let second = run_sync(
        &paths,
        &document,
        &mut state,
        &cas,
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall)),
    )
    .await;

    assert_eq!(
        (second.materialized_paths, second.skipped_paths, second.missing_paths),
        (0, 1, 0),
        "the second run resolves the recorded hash and finds the file correct: {second:?}",
    );
    let ops = recording.ops();
    assert!(
        !ops.iter().any(|op| matches!(op, ProgressOp::FinishWarning | ProgressOp::FinishError)),
        "a skipped entry is neither a warning nor a failure, got {ops:?}",
    );
}

/// The label installed immediately before a failed entry's finish carries
/// `[F]`, and a failure now reads the same way as a warning.
///
/// The failure is provoked through the folder arm rather than asserted
/// against a mock: a variant name of `..` is refused by the
/// path-component parser before any byte is written, which is the
/// cheapest real `Err` the materializer produces.
#[tokio::test]
async fn sync_hierarchy_marks_a_failed_folder_entry() {
    let root = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(root.path());
    let cas = open_hierarchy_cas(&paths).await;

    let mut document = single_media_document("src1", HierarchyPath::simple("album"));
    document.hierarchy_list_mut()[0].kind =
        mediapm_utils::Value::Raw::Stated(HierarchyNodeKind::MediaFolder);
    let source = document.media_map_mut().get_mut("src1").unwrap();
    source.steps.as_stated_mut().unwrap()[0].output_variants =
        mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
            "..".to_string(),
            OutputVariantValue::Generic(GenericOutputVariantConfig {
                kind: "primary".to_string(),
                ..Default::default()
            }),
        )]));
    let mut state = MediaPmState::default();
    let conductor_state = ConductorState::new_empty();
    let generated_doc = NickelDocument::default();

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let result = sync_hierarchy(
        &paths,
        &document,
        &mut state,
        &cas,
        &conductor_state,
        &generated_doc,
        &crate::conductor_bridge::sync::ToolDeployments::empty(),
        Some(Arc::new(recording.clone())),
        Some(Arc::new(overall)),
        None,
        crate::child_env::default_host_inherited_env_pairs(),
    )
    .await;

    assert!(result.is_err(), "a rejected variant name must fail the entry: {result:?}");
    let ops = recording.ops();
    // A folder is not a row, and the variant name is refused before any file
    // exists, so no entry row opens to carry a marker. The overall row is the
    // one that reports the failure.
    assert!(
        !ops.iter().any(|op| matches!(op, ProgressOp::AddBar { label, .. } if label == "album")),
        "no entry row opens for a variant refused before a file exists; got {ops:?}",
    );
    assert!(
        ops.iter().any(|op| matches!(op, ProgressOp::FinishError)),
        "the overall row must carry the error; got {ops:?}",
    );
}

/// The overall bar finalizes before the cache flush and the stale-path sweep,
/// and finishes only after them.
///
/// The flush and the sweep are cleanup, not measured work, so the bar must not
/// claim success while they still run. The recorded ops show the order the
/// phase itself controls: `BeginFinalizing` precedes the single terminal
/// `FinishSuccess`, and no success is recorded before it. A
/// [`FinalizingWitnessBar`] adds what the ops cannot say: the cleanup ran while
/// the bar was finalizing rather than before it.
#[tokio::test]
async fn sync_hierarchy_finalizes_before_finishing_the_overall_bar() {
    let workspace = mediapm_utils::temp::output_dir().unwrap();
    let paths = MediaPmPaths::from_root(workspace.path());
    let cas = open_hierarchy_cas(&paths).await;
    let payload = b"an entry the finalization order test finds written";
    let hash = cas.put(bytes::Bytes::from_static(payload)).await.unwrap();
    let document = resolvable_media_document(&hash.to_string());
    let mut state = MediaPmState::default();

    let first = run_sync(&paths, &document, &mut state, &cas, None, None).await;
    assert_eq!(first.materialized_paths, 1, "the first run writes the entry: {first:?}");

    // The flush only writes when this run confirmed something, so the file the
    // first run left would hide a flush that never ran: remove it and the
    // second run has to write it again.
    let cache_file = super::outputs::cache_file_path(&paths);
    std::fs::remove_file(&cache_file).expect("the first run wrote the output cache");
    // A path nothing declares: only the stale sweep removes it.
    let stale_path = paths.hierarchy_root_dir.join("stale-witness.txt");
    std::fs::write(&stale_path, b"stale").expect("stage the stale path");

    let (recording, overall) = RecordingProgressTracker::with_overall("materializing", 1);
    let witness = Arc::new(FinalizingWitnessBar {
        inner: overall,
        cache_file,
        stale_path,
        finalizing: AtomicBool::new(false),
        finished: AtomicBool::new(false),
    });
    let second = run_sync(
        &paths,
        &document,
        &mut state,
        &cas,
        Some(Arc::new(recording.clone())),
        Some(witness.clone() as Arc<dyn ProgressBarApi>),
    )
    .await;
    assert_eq!(second.skipped_paths, 1, "the second run finds the entry correct: {second:?}");

    let ops = recording.ops();
    let finalizing = ops
        .iter()
        .position(|op| matches!(op, ProgressOp::BeginFinalizing))
        .unwrap_or_else(|| panic!("a clean run finalizes its overall bar, got {ops:?}"));
    // The entry row finishes atomically, before finalizing; only the overall
    // bar's terminal finish follows it.
    assert_eq!(
        &ops[finalizing..],
        &[ProgressOp::BeginFinalizing, ProgressOp::FinishSuccess],
        "the overall bar finalizes and only then finishes, got {ops:?}",
    );
    assert!(
        ops[..finalizing].iter().any(|op| matches!(op, ProgressOp::FinishSuccess)),
        "the entry row finishes before the overall bar finalizes, got {ops:?}",
    );
    // The op sequence alone would still pass if `begin_finalizing` moved after
    // the flush and the sweep; the witness checks what the disk held at each
    // status transition instead.
    witness.finalizing_checks();
}

/// Overall handle that witnesses the post-loop cleanup running while the bar
/// is finalizing.
///
/// [`RecordingTrackedHandle`] keeps no status, so an op sequence cannot say
/// whether `begin_finalizing` ran before the flush and the stale sweep or
/// after them. This handle checks the workspace at the two status transitions
/// instead: finalizing starts while the output-cache file is still absent and
/// the stale path still exists, and the finish sees both cleanup steps done. The
/// bar is Finalizing for everything between the two, so the checks pin the
/// cleanup inside that window.
struct FinalizingWitnessBar {
    /// Handle that records every operation for the op-sequence assertions.
    inner: RecordingTrackedHandle,
    /// The output-cache file the flush writes.
    cache_file: PathBuf,
    /// A file under the hierarchy root that only the stale sweep removes.
    stale_path: PathBuf,
    /// Whether `begin_finalizing` ran, which the finish asserts.
    finalizing: AtomicBool,
    /// Whether the finish asserted, read back by the test so a witness that was
    /// never finished cannot pass silently.
    finished: AtomicBool,
}

impl FinalizingWitnessBar {
    /// Fails unless the finish ran and saw both cleanup steps behind it.
    fn finalizing_checks(&self) {
        assert!(
            self.finished.load(Ordering::SeqCst),
            "the overall bar never finished, so the witness checked nothing"
        );
    }
}

impl ProgressBarApi for FinalizingWitnessBar {
    fn begin_finalizing(&self) {
        assert!(
            !self.cache_file.exists(),
            "the output flush ran before the overall bar entered finalizing: {}",
            self.cache_file.display()
        );
        assert!(
            self.stale_path.exists(),
            "the stale sweep ran before the overall bar entered finalizing: {}",
            self.stale_path.display()
        );
        self.finalizing.store(true, Ordering::SeqCst);
        self.inner.begin_finalizing();
    }
    fn finish_success(&self) {
        assert!(
            self.finalizing.load(Ordering::SeqCst),
            "the overall bar finishes green without ever entering finalizing"
        );
        assert!(
            self.cache_file.exists(),
            "the output flush had not run when the overall bar finished: {}",
            self.cache_file.display()
        );
        assert!(
            !self.stale_path.exists(),
            "the stale sweep had not run when the overall bar finished: {}",
            self.stale_path.display()
        );
        self.finished.store(true, Ordering::SeqCst);
        self.inner.finish_success();
    }
    fn finish_error(&self) {
        self.inner.finish_error();
    }
    fn finish_warning(&self) {
        self.inner.finish_warning();
    }
    fn advance(&self, delta: u64) {
        self.inner.advance(delta);
    }
    fn snapshot(&self) -> TrackSnapshot {
        self.inner.snapshot()
    }
    fn is_finished(&self) -> bool {
        self.inner.is_finished()
    }
    fn set_position(&self, pos: u64) {
        self.inner.set_position(pos);
    }
    fn set_total(&self, total: u64) {
        self.inner.set_total(total);
    }
    fn set_prefix_components(&self, components: PrefixComponents) {
        self.inner.set_prefix_components(components);
    }
    fn set_suffix_components(&self, components: SuffixComponents) {
        self.inner.set_suffix_components(components);
    }
    fn set_truncation(&self, truncation: Arc<dyn BarLabelTruncation>) {
        ProgressBarApi::set_truncation(&self.inner, truncation);
    }
    fn restart(&self) {
        self.inner.restart();
    }
    fn set_style(&self, style: BarStyle) {
        self.inner.set_style(style);
    }
    fn set_animating(&self, animating: bool) {
        self.inner.set_animating(animating);
    }
    fn set_suppress_rate_eta(&self, suppress: bool) {
        self.inner.set_suppress_rate_eta(suppress);
    }
}

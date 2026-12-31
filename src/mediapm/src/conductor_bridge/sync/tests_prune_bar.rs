//! The prune bar, the screen it lands on, and the disabled-screen path.

use crate::output::ProgressScreen;
use crate::output::{DimensionSource, ProgressTerminal, TestDimensionSource};
use mediapm_conductor::{ConfigPayloadStaging, NickelDocument, ToolKindSpec, ToolSpec};
use mediapm_utils::progress::PrefixComponents;
use mediapm_utils::progress::recording::{ProgressOp, RecordingProgressTracker};
use std::collections::BTreeMap;
use std::sync::Mutex;

use super::tests_overall_bar::BlockedTailSync;
use super::*;

// A sync that has something to prune registers the `[prn]` bar on the screen
// that drives it, after the overall bar.
#[tokio::test]
async fn reconcile_desired_tools_registers_prune_bar_on_the_caller_screen() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    // Seed a generated doc holding one entry the rewrite must prune, so the
    // prune bar has a real total.
    let mut content_map = BTreeMap::new();
    content_map.insert("linux/user_script".to_string(), "blake3:manual".to_string());
    let tool_spec = ToolSpec {
        version: mediapm_utils::Value::Resolved::Default(None),
        name: "user_script".to_string(),
        kind: ToolKindSpec::default(),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
            "user_script@somehash".to_string(),
            tool_spec,
        )])),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    let tracker = RecordingProgressTracker::new();
    let state = MediaPmState::default();
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &BTreeMap::new(),
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &tracker,
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);
    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());
    let report = result.unwrap();
    assert!(
        report.pruned_tools >= 1,
        "fixture must prune the seeded manual entry, got {}",
        report.pruned_tools
    );

    let ops = tracker.ops();
    let labels: Vec<String> = ops
        .iter()
        .filter_map(|op| match op {
            ProgressOp::AddBar { label, .. } => Some(label.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        labels,
        vec!["syncing tools".to_string(), "pruning [prn]".to_string()],
        "the sync registers its overall bar, then the prune bar, on the caller's screen"
    );
    let prune_total = ops.iter().find_map(|op| match op {
        ProgressOp::AddBar { total, label } if label == "pruning [prn]" => Some(*total),
        _ => None,
    });
    assert_eq!(
        prune_total,
        Some(1),
        "prune bar total starts at the candidate count; the filesystem sweep grows it by the \
         entries it actually removes (the seeded manual entry, and an empty tools dir)"
    );
}

// The `[prn]` prune bar must reach the display: it is created on the screen
// that drives the sync (the caller's, when there is one) and the sync keeps
// that screen live until the prune phase is done. Asserted on a real draw
// target, because "nothing panicked" is exactly the failure mode this test
// exists to catch: the pre-fix code added the bar to an already-committed
// screen, whose finalized renderer ignored it, so the bar never rendered.
//
// Red in both directions: sourcing the bar from the sync's own fallback
// screen creates no bar here at all (the caller owns this screen), and
// joining the sync's own screen before the prune phase panics — see
// `reconcile_desired_tools_records_progress_ops`, which runs that path.
#[tokio::test]
async fn prune_bar_reaches_the_display() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    // Seed a generated doc holding one entry the rewrite must prune: it is
    // absent from the desired set, so the prune bar gets a real total.
    let mut content_map = BTreeMap::new();
    content_map.insert("linux/user_script".to_string(), "blake3:manual".to_string());
    let tool_spec = ToolSpec {
        version: mediapm_utils::Value::Resolved::Default(None),
        name: "user_script".to_string(),
        kind: ToolKindSpec::default(),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
            "user_script@somehash".to_string(),
            tool_spec,
        )])),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    // The caller-owned screen, drawing into a captured grid. The gate is
    // paired with the very `InMemoryTerm` the assertions read (`with_term_like`),
    // so the writer's frames land in it.
    let term = indicatif::InMemoryTerm::new(24, 80);
    let dims = Arc::new(TestDimensionSource::new((24, 80)));
    let terminal = ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_dim_source(dims as Arc<dyn DimensionSource>)
        .with_pre_roll_capture(Box::new(indicatif::InMemoryTerm::new(24, 80)))
        .with_ticker_enabled(false)
        .build();
    let screen = terminal.screen().build();

    let state = MediaPmState::default();
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &BTreeMap::new(),
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &screen,
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);
    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());
    let report = result.unwrap();
    assert!(
        report.pruned_tools >= 1,
        "fixture must prune the seeded manual entry, got {}",
        report.pruned_tools
    );

    terminal.tick();
    let contents = term.contents();
    let prune_line = contents.lines().find(|line| line.contains("[prn]")).map_or_else(
        || panic!("the `[prn]` bar must reach the display:\n{contents}"),
        str::to_owned,
    );
    // The bar renders `position/total`, so the whole count token is matched
    // rather than a `"/1"` substring: that substring also matches a bar
    // whose total is 100 (`1/100`), which would hide a wrong candidate
    // count. The position is 1 because the sync advances the prune bar once
    // per pruned document entry, and the tools directory is empty so the
    // filesystem sweep discovers nothing to add to the total.
    let counts: Vec<&str> =
        prune_line.split_whitespace().filter(|token| token.contains('/')).collect();
    assert_eq!(
        counts,
        vec!["1/1"],
        "the drawn prune bar must carry the candidate count plus the sweep's real removals \
         as its total: {prune_line:?}"
    );
}

/// A caller-owned screen with the inert behaviour of
/// [`ProgressScreen::disabled`] that remembers what the sync asked it for.
///
/// A disabled screen draws nothing and hands out no-op handles, so the bars
/// the sync routes through it are invisible from the outside: the recorded
/// `(label, reported total)` pairs are the only way a test can tell "the
/// sync asked for the prune bar and got an inert handle" apart from "the
/// sync never asked for the prune bar at all". The reported total is the
/// one the handle the disabled screen returned carries: `0` for a no-op
/// handle, the requested total for a live screen's handle.
struct RecordingDisabledScreen {
    /// The inert screen the sync is handed; it does the real work.
    inner: ProgressScreen,
    /// One `(label, reported total)` pair per `add_bar` call, in order.
    calls: Mutex<Vec<(String, u64)>>,
}

impl RecordingDisabledScreen {
    /// Create an inert screen whose `add_bar` calls are recorded.
    fn new() -> Self {
        Self { inner: ProgressScreen::disabled(), calls: Mutex::new(Vec::new()) }
    }

    /// The total the handle for `label` reported, or `None` when the sync
    /// never asked this screen for that bar.
    fn reported_total(&self, label: &str) -> Option<u64> {
        self.calls
            .lock()
            .expect("recording lock")
            .iter()
            .find(|(recorded, _)| recorded == label)
            .map(|(_, total)| *total)
    }
}

impl ProgressScreenApi for RecordingDisabledScreen {
    /// Record the request, then hand back the inert handle.
    fn add_bar(&self, total: u64, label: &str) -> Arc<dyn ProgressBarApi> {
        let handle = self.inner.add_bar(total, label);
        let reported = handle.snapshot().total;
        self.calls.lock().expect("recording lock").push((label.to_string(), reported));
        Arc::new(handle)
    }

    /// Log the components under the label they render to, so a
    /// structured bar is looked up the same way a string one is.
    fn add_bar_with_prefix(
        &self,
        total: u64,
        prefix: &PrefixComponents,
    ) -> Arc<dyn ProgressBarApi> {
        self.add_bar(total, &prefix.display_label())
    }

    /// Joining the inert screen is a no-op; delegate so the sync's join
    /// path stays exercised.
    fn join(&self) {
        self.inner.join();
    }
}

// The `--no-progress` path hands the disabled screen down as the caller's
// screen, so the prune bar is added to it. That must stay inert: the sync
// still routes the prune bar through this screen and still does its work,
// while every handle the screen hands out reports no total, so nothing is
// allocated and nothing draws.
//
// Both halves are asserted per label. The `[prn]` half is what separates
// this test from the other prune-bar tests: a prune bar sourced from the
// sync's own fallback screen is never requested here (the caller owns the
// screen), so `reported_total("pruning [prn]")` would be `None`, while a
// disabled screen that began allocating would report the candidate count.
#[tokio::test]
async fn prune_bar_is_inert_on_a_disabled_screen() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    let mut content_map = BTreeMap::new();
    content_map.insert("linux/user_script".to_string(), "blake3:manual".to_string());
    let tool_spec = ToolSpec {
        version: mediapm_utils::Value::Resolved::Default(None),
        name: "user_script".to_string(),
        kind: ToolKindSpec::default(),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(content_map),
            payload_staging: mediapm_utils::Value::Resolved::Explicit(ConfigPayloadStaging::Copy),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
            "user_script@somehash".to_string(),
            tool_spec,
        )])),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    let screen = RecordingDisabledScreen::new();
    let state = MediaPmState::default();
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &BTreeMap::new(),
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &screen,
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);
    assert!(result.is_ok(), "a disabled screen must not fail the sync: {:?}", result.err());
    assert!(result.unwrap().pruned_tools >= 1, "the prune must still run with progress disabled");
    assert_eq!(
        screen.reported_total("pruning [prn]"),
        Some(0),
        "the sync must route the prune bar through the caller's screen, and the disabled \
         screen must answer it with a no-op handle"
    );
    assert_eq!(
        screen.reported_total("syncing tools"),
        Some(0),
        "the overall bar must be inert on a disabled screen too"
    );
}

/// The `[prn]` bar is Finalizing while the filesystem sweep runs, and its
/// position never exceeds its total.
///
/// [`BlockedTailSync`] parks the sync at the sweep's entry, the nearest
/// injectable seam: the sweep is a `spawn_blocking` over filesystem calls with
/// nothing to park on, while the bar's `begin_finalizing` runs immediately
/// before it. The bar counts the pruned document entries at that point; the
/// sweep grows its total from the entries it discovers, so the seam sees a
/// complete document count and no terminal op.
#[test]
fn prune_bar_is_finalizing_during_the_filesystem_sweep() {
    let mut sync = BlockedTailSync::start();

    let ops = prune_bar_ops(&sync);
    assert!(
        ops.contains(&ProgressOp::BeginFinalizing),
        "the sweep runs under a finalizing bar: {ops:?}"
    );
    assert!(
        !ops.iter().any(|op| matches!(
            op,
            ProgressOp::FinishSuccess
                | ProgressOp::FinishWarning
                | ProgressOp::FinishError
                | ProgressOp::FinishAndClear
        )),
        "the bar does not finish before the sweep returns: {ops:?}"
    );
    let (total, position) = walk_prune_ops(&ops);
    assert!(
        position <= total,
        "the document rewrite is counted before the sweep starts: {position}/{total}"
    );

    sync.release_and_join();

    let ops = prune_bar_ops(&sync);
    let (total, position) = walk_prune_ops(&ops);
    assert_eq!(position, total, "the bar is full once the sweep returns: {ops:?}");
    assert_eq!(
        ops.last(),
        Some(&ProgressOp::FinishSuccess),
        "the bar finishes successfully after the sweep: {ops:?}"
    );
}

/// The sweep's real removals reach the `[prn]` bar.
///
/// [`BlockedTailSync`] seeds one stale provisioned tree under the tools root;
/// the sweep removes it and reports every entry. The bar's total must grow by
/// exactly that tree's disk count and its position by the same, so the final
/// total is the document candidate count plus the swept entries. A sweep that
/// never reported would leave the bar at its document count (this fails), and
/// one that reported removals without announcements would overrun (the walk
/// asserts that too).
#[test]
fn the_sweep_grows_the_prune_bar_by_the_entries_it_removes() {
    let mut sync = BlockedTailSync::start();
    let swept_entries = sync.stale_tree_entries();

    sync.release_and_join();

    let ops = prune_bar_ops(&sync);
    let initial_total = ops
        .iter()
        .find_map(|op| match op {
            ProgressOp::AddBar { total, .. } => Some(*total),
            _ => None,
        })
        .expect("the prune bar is registered for the seeded candidate");
    let grown_to = ops
        .iter()
        .filter_map(|op| match op {
            ProgressOp::SetTotal { total } => Some(*total),
            _ => None,
        })
        .next_back()
        .expect("the sweep announces the entries it is about to remove");
    let advanced: u64 = ops
        .iter()
        .filter_map(|op| match op {
            ProgressOp::Advance { delta } => Some(*delta),
            _ => None,
        })
        .sum();

    assert_eq!(
        grown_to - initial_total,
        swept_entries,
        "the total grows by exactly the swept tree's disk count: {ops:?}"
    );
    assert_eq!(
        advanced,
        initial_total + swept_entries,
        "the document candidate and every swept entry are each advanced once: {ops:?}"
    );
    let (total, position) = walk_prune_ops(&ops);
    assert_eq!(position, total, "the bar ends full: {ops:?}");
}

/// The `[prn]` bar ends yellow when the sweep leaves an entry behind.
///
/// Sync-level, because the ending is decided where the sweep's warnings are
/// handed back: the bar's own rule is shared with the overall bar, but a call
/// site that passed no warnings, or finished green, would still pass a unit
/// test of that rule. The stale entry's `lock` is a directory, so it can never
/// be opened and the sweep reports it on any account; a permission-blocked
/// tree would be removed by root, which would make this test pass for the
/// wrong reason. The same warning list reaches the overall bar, so the row and
/// the summary agree.
#[test]
fn the_prune_bar_ends_warning_when_the_sweep_leaves_an_entry_behind() {
    let mut sync = BlockedTailSync::start_with_stale_entry(|stale| {
        std::fs::remove_file(stale.join("lock")).expect("remove the seeded lock");
        std::fs::create_dir(stale.join("lock")).expect("seed a directory named lock");
    });

    sync.release_and_join();

    let prune_ops = prune_bar_ops(&sync);
    assert_eq!(
        prune_ops.last(),
        Some(&ProgressOp::FinishWarning),
        "a sweep that could not remove an entry must end the `[prn]` bar yellow ([W]), not \
         green: {prune_ops:?}"
    );
    assert!(
        !prune_ops.contains(&ProgressOp::FinishSuccess),
        "the prune bar must not finish green as well: {prune_ops:?}"
    );
    let overall_ops = overall_bar_ops(&sync);
    assert_eq!(
        overall_ops.last(),
        Some(&ProgressOp::FinishWarning),
        "the overall bar reports the sweep's warning too: {overall_ops:?}"
    );
}

/// A stale tool directory alone opens the `[prn]` bar, grows it, and finishes it.
///
/// The sweep runs whether or not the document had anything to prune, so a stale
/// entry with no candidate used to be removed under the overall row's
/// Finalizing state with no row of its own. The bar opens on the sweep's
/// pre-check, starts at zero because the rewrite dropped nothing, and takes its
/// whole total from `RetainEvent::Expected`.
#[tokio::test]
async fn a_stale_tool_dir_alone_opens_grows_and_finishes_the_prune_bar() {
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    // A provisioned entry no active tool claims: the payload tree the sweep
    // walks and the lock file it probes.
    let stale_entry = paths.tools_dir.join("stale-tool@somehash");
    std::fs::create_dir_all(stale_entry.join("payload")).expect("seed the stale payload dir");
    std::fs::write(stale_entry.join("payload").join("file"), b"bytes").expect("seed a stale file");
    std::fs::write(stale_entry.join("lock"), b"").expect("seed the stale lock");

    let tracker = RecordingProgressTracker::new();
    let state = MediaPmState::default();
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &BTreeMap::new(),
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root.path()),
        None,
        &tracker,
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);
    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());

    let recorded = tracker.recorded();
    let (bar, initial_total) = recorded
        .iter()
        .find_map(|entry| match &entry.op {
            ProgressOp::AddBar { total, label } if label == "pruning [prn]" => {
                Some((entry.bar, *total))
            }
            _ => None,
        })
        .expect("a stale tool directory must open the `[prn]` bar");
    assert_eq!(initial_total, 0, "with no document candidate the bar starts at zero");
    let ops: Vec<ProgressOp> =
        recorded.iter().filter(|entry| entry.bar == bar).map(|entry| entry.op.clone()).collect();
    let grown_to = ops
        .iter()
        .filter_map(|op| match op {
            ProgressOp::SetTotal { total } => Some(*total),
            _ => None,
        })
        .next_back()
        .expect("the sweep announces the entries it is about to remove");
    assert!(grown_to > initial_total, "the bar grows by the swept entries: {ops:?}");
    let advanced: u64 = ops
        .iter()
        .filter_map(|op| match op {
            ProgressOp::Advance { delta } => Some(*delta),
            _ => None,
        })
        .sum();
    assert_eq!(advanced, grown_to, "every announced entry is advanced once: {ops:?}");
    assert_eq!(
        ops.last(),
        Some(&ProgressOp::FinishSuccess),
        "the sweep ends the bar green: {ops:?}"
    );
    assert!(!stale_entry.exists(), "the stale tree the bar counted is gone");
}

/// The recorded ops of the `[prn]` bar, in order.
fn prune_bar_ops(sync: &BlockedTailSync) -> Vec<ProgressOp> {
    bar_ops(sync, "pruning [prn]")
}

/// The recorded ops of the overall `syncing tools` bar, in order.
fn overall_bar_ops(sync: &BlockedTailSync) -> Vec<ProgressOp> {
    bar_ops(sync, "syncing tools")
}

/// The recorded ops of the bar registered under `label`, in order.
fn bar_ops(sync: &BlockedTailSync, label: &str) -> Vec<ProgressOp> {
    let recorded = sync.recorded();
    let bar = recorded
        .iter()
        .find_map(|entry| match &entry.op {
            ProgressOp::AddBar { label: added, .. } if added == label => Some(entry.bar),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the `{label}` bar is registered: {recorded:?}"));
    recorded.iter().filter(|entry| entry.bar == bar).map(|entry| entry.op.clone()).collect()
}

/// Replays a bar's ops, asserting the position never exceeds the total, and
/// returns the final `(total, position)`.
fn walk_prune_ops(ops: &[ProgressOp]) -> (u64, u64) {
    let mut total = 0u64;
    let mut position = 0u64;
    for op in ops {
        match op {
            ProgressOp::AddBar { total: added, .. } | ProgressOp::SetTotal { total: added } => {
                total = *added;
            }
            ProgressOp::Advance { delta } => {
                position += delta;
                assert!(position <= total, "the prune bar overran its total: {position}/{total}");
            }
            ProgressOp::SetPosition { pos } => {
                position = *pos;
                assert!(position <= total, "the prune bar overran its total: {position}/{total}");
            }
            _ => {}
        }
    }
    (total, position)
}

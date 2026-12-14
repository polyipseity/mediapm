//! Client-defined bar-label truncation contract tests.
//!
//! Validates that the conductor-owned label structs implement
//! [`BarLabelTruncation`] with the allocation policy: a worker bar renders
//! a tally only from its own `completed`/`total` fields (and drops the
//! renderer-supplied pair), while a step bar carries that tally in the
//! suffix only, so the prefix holds names and the suffix
//! holds counts. The status marker is reserved first and always drawn whole;
//! the tool is sized next; workflow and step split what remains evenly; and
//! the worker's activity tag is drawn only from columns left after those,
//! so it yields first. The inline `allocation_policy` module in
//! `progress_labels.rs` pins the split mechanics; the tests here pin the
//! field-order contracts and the widths at which each field changes shape.

use mediapm_conductor::orchestration::progress_labels::{StepBarLabel, WorkerBarLabel};
use mediapm_utils::progress::{BarLabelTruncation, SuffixComponents};

/// Visible columns of a rendered row. A worker marker's SGR escapes add bytes
/// but no columns, so a width bound has to ignore them.
fn visible_width(row: &str) -> usize {
    let mut count = 0;
    let mut in_escape = false;
    for ch in row.chars() {
        if in_escape {
            if ch == 'm' {
                in_escape = false;
            }
        } else if ch == '\x1b' {
            in_escape = true;
        } else {
            count += 1;
        }
    }
    count
}

#[test]
fn worker_label_ignores_a_populated_tally_in_the_suffix() {
    let label = WorkerBarLabel {
        status_marker: String::new(),
        workflow_id: "wf".into(),
        step_id: "s1".into(),
        tool: "echo@v1".into(),
        activity: "active".into(),
        completed: String::new(),
        total: String::new(),
    };
    // The tally a worker renders comes only from the label's own fields,
    // which are empty here. The renderer separately offers a count/total
    // pair in the suffix components, so the label has to drop that pair
    // deliberately rather than echo it: this fails if `suffix_segments`
    // ever starts emitting the renderer's count/total.
    let suffix = SuffixComponents {
        count: "3".into(),
        total: "10".into(),
        elapsed: "2m 05s".into(),
        ..Default::default()
    };
    let out = label.truncate_suffix(80, &suffix);
    assert!(!out.contains("3/10"), "worker suffix must not carry a tally: {out:?}");
    assert!(out.contains("2m 05s"), "worker suffix lost elapsed: {out:?}");

    // The prefix names the workflow and the step, then closes with the
    // activity marker; the tool identity lives in the suffix.
    let wide = label.truncate_prefix(80);
    assert_eq!(wide, "wf s1 [active]");
    assert!(out.ends_with("echo@v1"), "the tool is the suffix's last field: {out:?}");
}

#[test]
fn worker_label_tight_prefix_keeps_the_names_and_sheds_the_tag() {
    let label = WorkerBarLabel {
        status_marker: String::new(),
        workflow_id: "wf".into(),
        step_id: "s1".into(),
        tool: "mediapm-conductor-builtin-archive".into(),
        activity: "active".into(),
        completed: String::new(),
        total: String::new(),
    };
    // The tool no longer competes for prefix columns, so both short names
    // survive whole; the activity tag is what yields, and at 12 columns
    // there is no room left for it.
    let tight = label.truncate_prefix(12);
    assert_eq!(tight, "wf s1");
    assert!(!tight.contains("[active]"), "activity yields before the names: {tight:?}");
    // One column pair wider and the tag returns: it is dropped whole, not
    // shortened.
    assert_eq!(label.truncate_prefix(14), "wf s1 [active]");
}

#[test]
fn worker_label_idle_renders_its_activity_marker() {
    let label = WorkerBarLabel {
        status_marker: String::new(),
        workflow_id: String::new(),
        step_id: String::new(),
        tool: "archive".into(),
        activity: "idle".into(),
        completed: String::new(),
        total: String::new(),
    };
    // The tool name is deliberately not "idle", so it cannot stand in for the
    // marker; the assertion is on the bracketed form the label renders.
    let prefix = label.truncate_prefix(40);
    assert_eq!(prefix, "[idle]");
    // The tool identity is in the suffix, bare.
    assert_eq!(label.truncate_suffix(40, &SuffixComponents::default()), "archive");
}

#[test]
fn step_label_keeps_the_version_in_the_prefix_and_the_tool_in_the_suffix() {
    // One field each: the version stays beside the names, and the identity
    // moves to the suffix after the timing. Neither brackets the other.
    let label = StepBarLabel {
        status_marker: String::new(),
        workflow_id: "wf".into(),
        step_id: "s1".into(),
        tool: "echo@v1".into(),
        version: "1.2.3".into(),
        completed: "1".into(),
        total: "4".into(),
    };
    assert_eq!(label.truncate_prefix(80), "wf s1 1.2.3");
    let suffix = SuffixComponents { elapsed: "23s".into(), ..Default::default() };
    assert_eq!(label.truncate_suffix(80, &suffix), "1/4 23s echo@v1");
}

#[test]
fn step_label_sizes_the_version_before_the_names() {
    // The version is reserved ahead of the names, so at 40 it comes through
    // whole and the long workflow is what gets cut.
    let label = StepBarLabel {
        status_marker: String::new(),
        workflow_id: "mediapm.media.workflow-alpha".into(),
        step_id: "s3".into(),
        tool: "ffmpeg".into(),
        version: "v7.1".into(),
        completed: String::new(),
        total: String::new(),
    };
    assert_eq!(label.truncate_prefix(40), "mediapm.media.workflow-alpha s3 v7.1");

    // At 9 the names are held at their floor, so the version is the field that
    // gives columns back, and it keeps its head: `v`.
    assert_eq!(label.truncate_prefix(9), "lpha s3 v");
}

#[test]
fn step_label_omits_the_tool_from_the_prefix() {
    // The tool has no prefix rendering any more, with or without a version.
    let label = StepBarLabel {
        status_marker: String::new(),
        workflow_id: "default".into(),
        step_id: "s3".into(),
        tool: "media-tagger".into(),
        version: String::new(),
        completed: String::new(),
        total: String::new(),
    };
    assert_eq!(label.truncate_prefix(40), "default s3");
    assert_eq!(label.truncate_suffix(40, &SuffixComponents::default()), "media-tagger");
}

/// Visible width of the leading `[F] wf s1` head a step bar shares with a
/// worker bar: the narrowest width at which both names survive whole under
/// the even split. The step bar also carries a version, but it gives its
/// columns back to hold the names at their floor, so the head survives at the
/// same width.
const STEP_HEAD_WIDTH: usize = 10;
/// Visible width of the leading `[F] wf s1` head on a worker bar. See
/// [`STEP_HEAD_WIDTH`]; the two labels share the allocation.
const WORKER_HEAD_WIDTH: usize = 10;

#[test]
fn step_label_head_survives_across_narrow_widths() {
    let label = StepBarLabel {
        status_marker: "F".into(),
        workflow_id: "wf".into(),
        step_id: "s1".into(),
        tool: "echo@v1".into(),
        version: "9.9.9".into(),
        completed: "1".into(),
        total: "4".into(),
    };
    for width in STEP_HEAD_WIDTH..=20 {
        let out = label.truncate_prefix(width);
        assert!(out.contains("[F]"), "status lost at width {width}: {out:?}");
        assert!(out.contains("wf"), "workflow lost at width {width}: {out:?}");
        assert!(out.contains("s1"), "step lost at width {width}: {out:?}");
        assert!(visible_width(&out) <= width, "overflowed at width {width}: {out:?}");
    }
}

#[test]
fn step_label_keeps_the_names_before_the_version() {
    // The version is the reserved field: it gives columns back once a name
    // would fall below its floor, and it is gone whole before either name is.
    let label = StepBarLabel {
        status_marker: String::new(),
        workflow_id: "wf".into(),
        step_id: "s1".into(),
        tool: "echo@v1".into(),
        version: "1.2.3".into(),
        completed: "1".into(),
        total: "4".into(),
    };
    assert_eq!(label.truncate_prefix(15), "wf s1 1.2.3");
    assert_eq!(label.truncate_prefix(10), "wf s1 1.2.");
    assert_eq!(label.truncate_prefix(6), "wf s1");
}

#[test]
fn worker_label_head_survives_across_narrow_widths() {
    let label = WorkerBarLabel {
        status_marker: "F".into(),
        workflow_id: "wf".into(),
        step_id: "s1".into(),
        tool: "echo@v1".into(),
        activity: "active".into(),
        completed: String::new(),
        total: String::new(),
    };
    for width in WORKER_HEAD_WIDTH..=20 {
        let out = label.truncate_prefix(width);
        assert!(out.contains("[F]"), "status lost at width {width}: {out:?}");
        assert!(out.contains("wf"), "workflow lost at width {width}: {out:?}");
        assert!(out.contains("s1"), "step lost at width {width}: {out:?}");
        assert!(visible_width(&out) <= width, "overflowed at width {width}: {out:?}");
    }
}

#[test]
fn worker_label_sheds_the_activity_tag_before_the_names() {
    // The activity tag is drawn only from columns left after the marker and
    // names, so it is the first field gone and comes back whole as soon as
    // the row has room for all eight of its columns.
    let label = WorkerBarLabel {
        status_marker: "F".into(),
        workflow_id: "wf".into(),
        step_id: "s1".into(),
        tool: "echo@v1".into(),
        activity: "active".into(),
        completed: String::new(),
        total: String::new(),
    };
    // The worker marker is red: its escapes take no visible columns.
    let red_f = "\x1b[31m[F]\x1b[0m";
    // 17: marker and names fit, the 8-column tag does not (one column short).
    assert_eq!(label.truncate_prefix(17), format!("{red_f} wf s1"));
    // 18: exactly enough left after the row for the tag.
    assert_eq!(label.truncate_prefix(18), format!("{red_f} wf s1 [active]"));
}

#[test]
fn step_label_renders_the_tally_once_and_only_in_the_suffix() {
    // Names live in the prefix and counts live in the suffix, so the tally
    // leaves the prefix entirely. The renderer offers its own count and total
    // in the suffix components, and the label renders its own tally from its
    // own fields, so a label that echoed the renderer's count as well would
    // put the same figure on the row twice.
    let label = StepBarLabel {
        status_marker: String::new(),
        workflow_id: "wf".into(),
        step_id: "s1".into(),
        tool: "echo@v1".into(),
        version: "7.1".into(),
        completed: "1".into(),
        total: "3".into(),
    };
    let suffix = SuffixComponents {
        count: "1".into(),
        total: "3".into(),
        elapsed: "23s".into(),
        ..Default::default()
    };
    let prefix = label.truncate_prefix(80);
    assert!(!prefix.contains("1/3"), "tally must not render in the prefix: {prefix:?}");
    let out = label.truncate_suffix(80, &suffix);
    assert_eq!(out.matches("1/3").count(), 1, "tally rendered more than once: {out:?}");
    assert!(out.starts_with("1/3 23s"), "tally should lead the suffix: {out:?}");
    assert!(out.ends_with("echo@v1"), "the tool should trail the timing: {out:?}");
}

#[test]
fn step_label_clips_a_long_version_from_the_end() {
    // A version numbers itself from the left, so the clip keeps its head: the
    // names are whole at both widths and only the version shortens.
    let label = StepBarLabel {
        status_marker: String::new(),
        workflow_id: "wf".into(),
        step_id: "s1".into(),
        tool: "echo@v1".into(),
        version: "9.9.9.9.9".into(),
        completed: "1".into(),
        total: "4".into(),
    };
    assert_eq!(label.truncate_prefix(12), "wf s1 9.9.9.");
    assert_eq!(label.truncate_prefix(9), "wf s1 9.9");
}

#[test]
fn worker_tool_in_the_suffix_keeps_its_head() {
    // A tool identity longer than its budget is clipped from the end, so the
    // row keeps the part that names the tool. The prefix, which no longer
    // holds the tool at all, still renders its activity tag.
    let label = WorkerBarLabel {
        status_marker: String::new(),
        workflow_id: String::new(),
        step_id: String::new(),
        tool: "a-very-long-tool-name-that-exceeds-the-maximum-width-limit".into(),
        activity: "active".into(),
        completed: String::new(),
        total: String::new(),
    };
    let tight = label.truncate_suffix(20, &SuffixComponents::default());
    assert_eq!(tight, "a-very-long-tool-nam");
    assert_eq!(tight.chars().count(), 20, "the clip must fill the budget: {tight:?}");
    assert_eq!(label.truncate_prefix(20), "[active]");
}

#[test]
fn worker_suffix_keeps_auto_derived_timing_fields() {
    // A worker suffix may carry a tally from the label's own fields, but
    // the renderer separately supplies auto-derived elapsed, rate, and ETA
    // in the suffix argument it passes to `truncate_suffix`. Those fields
    // must survive:
    // dropping them would silently remove timing information from every
    // worker bar, which no other test in this file would catch.
    let label = WorkerBarLabel {
        status_marker: String::new(),
        workflow_id: String::new(),
        step_id: String::new(),
        tool: String::new(),
        activity: "active".into(),
        completed: String::new(),
        total: String::new(),
    };
    let suffix = SuffixComponents {
        elapsed: "1m 30s".into(),
        rate: Some("2.1 MiB/s".into()),
        eta: Some("00:45".into()),
        custom: String::new(),
        ..Default::default()
    };
    let out = label.truncate_suffix(80, &suffix);
    assert!(out.contains("1m 30s"), "elapsed lost: {out:?}");
    assert!(out.contains("2.1 MiB/s"), "rate lost: {out:?}");
    assert!(out.contains("00:45"), "eta lost: {out:?}");
}

#[test]
fn step_label_clips_a_long_version_keeping_its_head() {
    // With every other field empty the version is the only segment, so the
    // clip has nothing to fall back on and the result is the head of the
    // value at exactly the budget.
    let label = StepBarLabel {
        status_marker: String::new(),
        workflow_id: String::new(),
        step_id: String::new(),
        tool: String::new(),
        version: "extremely-long-version-that-exceeds-the-maximum-width-limit".into(),
        completed: String::new(),
        total: String::new(),
    };
    let tight = label.truncate_prefix(20);
    assert_eq!(tight, "extremely-long-versi");
    assert_eq!(tight.chars().count(), 20);
}

#[test]
fn step_suffix_keeps_the_leading_tally_and_timing_fields() {
    // The tally is the step bar's only count and renders in the suffix, and the
    // renderer separately supplies auto-derived elapsed, rate and ETA in the
    // suffix argument. Both must reach the rendered suffix: the timing fields
    // reach it only through that argument, so a `suffix_segments` that stopped
    // reading them would silently strip timing from every step bar, and no
    // other test in this file would catch it.
    let label = StepBarLabel {
        status_marker: String::new(),
        workflow_id: String::new(),
        step_id: String::new(),
        tool: String::new(),
        version: String::new(),
        completed: "3".into(),
        total: "10".into(),
    };
    let suffix = SuffixComponents {
        elapsed: "2m 05s".into(),
        rate: Some("1.4 MiB/s".into()),
        eta: Some("01:12".into()),
        ..Default::default()
    };

    // Wide enough for every field: all four must be present.
    let wide = label.truncate_suffix(80, &suffix);
    assert!(wide.contains("3/10"), "tally lost: {wide:?}");
    assert!(wide.contains("2m 05s"), "elapsed lost: {wide:?}");
    assert!(wide.contains("1.4 MiB/s"), "rate lost: {wide:?}");
    assert!(wide.contains("01:12"), "eta lost: {wide:?}");

    // Too narrow for all four. Segments yield from the tail, so the tally
    // leads the order and is the last one standing; the timing fields are
    // surrendered whole rather than clipped, because none of them is elastic.
    let tight = label.truncate_suffix(10, &suffix);
    assert_eq!(tight, "3/10", "tight case must keep the leading tally whole: {tight:?}");
}

/// The step row's identifying fields under the allocation policy: the
/// workflow and step split width evenly, and the status marker is reserved
/// so it stands even when both names are gone.
///
/// The widths below each straddle one of those boundaries. At 16 everything
/// fits; below it the names split what remains and the workflow keeps its
/// tail while the step keeps its head, so both survive before either
/// disappears; and once the names are gone the marker still draws — a `[F]`
/// a row could not carry would read as a succeeded one, which is the one
/// thing a row must not do.
#[test]
fn step_label_splits_the_names_evenly_and_keeps_the_marker() {
    let label = StepBarLabel {
        status_marker: "F".into(),
        workflow_id: "wf".into(),
        step_id: "s1".into(),
        tool: "echo".into(),
        version: String::new(),
        completed: String::new(),
        total: String::new(),
    };
    // At 16 the whole row fits, marker included.
    assert_eq!(label.truncate_prefix(16), "\x1b[31m[F]\x1b[0m wf s1");
    // The marker is reserved first, so it stands at every width down to its own.
    assert_eq!(label.truncate_prefix(10), "\x1b[31m[F]\x1b[0m wf s1");
    assert_eq!(label.truncate_prefix(9), "\x1b[31m[F]\x1b[0m wf s1");
    // Below that each name shrinks toward its natural width; a name that
    // cannot reach its floor is dropped rather than drawn as a one-column
    // fragment that says nothing.
    assert_eq!(label.truncate_prefix(8), "\x1b[31m[F]\x1b[0m wf");
    assert_eq!(label.truncate_prefix(7), "\x1b[31m[F]\x1b[0m");
    // The names gone, the marker stands alone until it cannot fit at all.
    assert_eq!(label.truncate_prefix(6), "\x1b[31m[F]\x1b[0m");
    assert_eq!(label.truncate_prefix(3), "\x1b[31m[F]\x1b[0m");
    assert_eq!(label.truncate_prefix(2), "");
}

/// A worker row's suffix gives up its trailing timing columns first, so a
/// narrow row still names how long it has been running.
///
/// The widths below straddle each boundary, so a suffix that listed the fields
/// in another order would keep the wrong one at the width where only one
/// survives. None of the four is elastic, so width can only drop them whole.
#[test]
fn worker_suffix_yields_eta_then_rate_before_the_elapsed() {
    let label = WorkerBarLabel {
        status_marker: String::new(),
        workflow_id: String::new(),
        step_id: String::new(),
        tool: String::new(),
        activity: "active".into(),
        completed: String::new(),
        total: String::new(),
    };
    let suffix = SuffixComponents {
        elapsed: "1m 30s".into(),
        rate: Some("2.1 MiB/s".into()),
        eta: Some("00:45".into()),
        custom: "queued".into(),
        ..Default::default()
    };
    // `custom` is the one elastic field, so it is clipped rather than dropped
    // at the widths between the timing boundaries. Those are the widths at which
    // one fewer timing column survives, and which one it is says the order.
    assert_eq!(label.truncate_suffix(30, &suffix), "1m 30s 2.1 MiB/s 00:45 queued");
    assert_eq!(label.truncate_suffix(29, &suffix), "1m 30s 2.1 MiB/s 00:45 queued");
    assert_eq!(label.truncate_suffix(22, &suffix), "1m 30s 2.1 MiB/s 00:45");
    assert_eq!(label.truncate_suffix(21, &suffix), "1m 30s 2.1 MiB/s");
    assert_eq!(label.truncate_suffix(16, &suffix), "1m 30s 2.1 MiB/s");
    assert_eq!(label.truncate_suffix(15, &suffix), "1m 30s");
    assert_eq!(label.truncate_suffix(6, &suffix), "1m 30s");
    assert_eq!(label.truncate_suffix(5, &suffix), "");
}

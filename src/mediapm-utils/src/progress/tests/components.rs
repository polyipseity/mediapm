use super::*;

// ---- render_prefix_components tests (Phase 2) -----------------------

#[test]
fn render_prefix_components_renders_fields_markers_and_reset() {
    use super::super::TrackStatus;
    use super::super::inner::{PrefixComponents, render_prefix_components};

    let cases: &[(PrefixComponents, TrackStatus, &str, &str)] = &[
        (
            PrefixComponents {
                marker: String::new(),
                tool_name: "wget".into(),
                version: "1.2.3".into(),
                phase: "fch".into(),
                count: "2".into(),
                total: "5".into(),
            },
            TrackStatus::Active,
            "\x1b[0mwget 1.2.3 [fch] 2/5",
            "all fields rendered",
        ),
        (
            PrefixComponents {
                marker: String::new(),
                tool_name: "wget".into(),
                version: String::new(),
                phase: "fch".into(),
                count: "2".into(),
                total: "5".into(),
            },
            TrackStatus::Active,
            "\x1b[0mwget [fch] 2/5",
            "version omitted when empty",
        ),
        (
            PrefixComponents {
                marker: String::new(),
                tool_name: "wget".into(),
                version: String::new(),
                phase: String::new(),
                count: String::new(),
                total: String::new(),
            },
            TrackStatus::Active,
            "\x1b[0mwget",
            "only tool name when rest empty",
        ),
        (
            PrefixComponents {
                marker: String::new(),
                tool_name: "wget".into(),
                version: "1.2.3".into(),
                phase: String::new(),
                count: String::new(),
                total: String::new(),
            },
            TrackStatus::Active,
            "\x1b[0mwget 1.2.3",
            "version without phase/count",
        ),
    ];

    for (parts, status, expected, label) in cases {
        let result = render_prefix_components(parts, *status);
        assert_eq!(result, *expected, "{label}");
        assert!(result.starts_with("\x1b[0m"), "{label}: reset prefix");
    }

    // Normal states with an empty marker render no bracket.
    for status in [TrackStatus::Active, TrackStatus::Success] {
        let result = render_prefix_components(
            &PrefixComponents {
                marker: String::new(),
                tool_name: "child".into(),
                version: String::new(),
                phase: String::new(),
                count: String::new(),
                total: String::new(),
            },
            status,
        );
        assert_eq!(result, "\x1b[0mchild", "{status:?}: no bracket for empty marker");
    }
}

#[test]
fn render_prefix_components_renders_markers_by_status() {
    use super::super::TrackStatus;
    use super::super::inner::{PrefixComponents, render_prefix_components};

    assert_eq!(
        render_prefix_components(
            &PrefixComponents {
                marker: "F".into(),
                tool_name: "wget".into(),
                version: "1.2.3".into(),
                phase: "fch".into(),
                count: "2".into(),
                total: "5".into(),
            },
            TrackStatus::Failed,
        ),
        "\x1b[0m\x1b[31m[F]\x1b[0m wget 1.2.3 [fch] 2/5",
        "failed marker rendered red"
    );
    assert_eq!(
        render_prefix_components(
            &PrefixComponents {
                marker: "W".into(),
                tool_name: "wget".into(),
                version: "1.2.3".into(),
                phase: "fch".into(),
                count: "2".into(),
                total: "5".into(),
            },
            TrackStatus::Warning,
        ),
        "\x1b[0m\x1b[33m[W]\x1b[0m wget 1.2.3 [fch] 2/5",
        "warning marker rendered yellow"
    );
    assert_eq!(
        render_prefix_components(
            &PrefixComponents {
                marker: "F".into(),
                tool_name: "wget".into(),
                version: String::new(),
                phase: String::new(),
                count: String::new(),
                total: String::new(),
            },
            TrackStatus::Active,
        ),
        "\x1b[0m[F] wget",
        "marker bracket uncolored for normal status"
    );

    // A non-normal marker glyph is still rendered uncolored for non-failed/warning status.
    let warning_parts = PrefixComponents {
        marker: "W".into(),
        tool_name: "wget".into(),
        version: String::new(),
        phase: String::new(),
        count: String::new(),
        total: String::new(),
    };
    assert_eq!(
        render_prefix_components(&warning_parts, TrackStatus::Active),
        "\x1b[0m[W] wget",
        "active renders marker uncolored"
    );
    assert_eq!(
        render_prefix_components(&warning_parts, TrackStatus::Success),
        "\x1b[0m[W] wget",
        "success renders marker uncolored"
    );
}

/// Render truncated prefix components with Active status for assertions.
fn render_prefix(parts: &super::super::inner::PrefixComponents) -> String {
    super::super::inner::render_prefix_components(parts, super::super::TrackStatus::Active)
}

// ---- Regression: TrackStatus marker behavior (post-simplification) ----

#[test]
fn regression_finish_warning_stores_warning_and_decodes() {
    let h = ProgressBarHandle::new(10);
    assert!(!h.is_finished());
    h.finish_warning();
    assert!(h.is_finished(), "finish_warning marks the handle finished");
    assert_eq!(h.snapshot().status, TrackStatus::Warning, "finish_warning stores Warning");
}

#[test]
fn regression_finish_error_stores_failed_and_decodes() {
    let h = ProgressBarHandle::new(10);
    h.finish_error();
    assert!(h.is_finished(), "finish_error marks the handle finished");
    assert_eq!(h.snapshot().status, TrackStatus::Failed, "finish_error stores Failed");
}

#[test]
fn regression_finish_success_stores_success_and_decodes() {
    let h = ProgressBarHandle::new(10);
    h.finish_success();
    assert!(h.is_finished(), "finish_success marks the handle finished");
    assert_eq!(h.snapshot().status, TrackStatus::Success, "finish_success stores Success");
}

#[test]
fn regression_bar_color_code_status_codes() {
    assert_eq!(super::super::inner::bar_color_code(TrackStatus::Failed, false), "31");
    assert_eq!(super::super::inner::bar_color_code(TrackStatus::Warning, false), "33");
    assert_eq!(super::super::inner::bar_color_code(TrackStatus::Success, false), "32");
    // Finalizing is cyan for child rows; overall rows keep magenta while finalizing.
    assert_eq!(super::super::inner::bar_color_code(TrackStatus::Finalizing, false), "36");
    assert_eq!(super::super::inner::bar_color_code(TrackStatus::Finalizing, true), "35");
}

#[test]
fn regression_snapshot_status_code_round_trip() {
    // Each known status decodes back to the correct TrackStatus via the
    // public finish_* API. The `_ => Success` fallback for unknown codes
    // is covered by the inner-module unit test below.
    let active = ProgressBarHandle::new(10);
    assert_eq!(active.snapshot().status, TrackStatus::Active);

    let success = ProgressBarHandle::new(10);
    success.finish_success();
    assert_eq!(success.snapshot().status, TrackStatus::Success);

    let failed = ProgressBarHandle::new(10);
    failed.finish_error();
    assert_eq!(failed.snapshot().status, TrackStatus::Failed);

    let warning = ProgressBarHandle::new(10);
    warning.finish_warning();
    assert_eq!(warning.snapshot().status, TrackStatus::Warning);

    // Finalizing stores code 4 and reads back as itself (not the Success
    // fallback), so the style key sees a distinct status.
    let finalizing = ProgressBarHandle::new(10);
    finalizing.begin_finalizing();
    assert_eq!(finalizing.snapshot().status, TrackStatus::Finalizing);

    // finish_and_clear stores code 5, which the snapshot decoder maps to
    // Success (the `_ => Success` fallback arm).
    let cleared = ProgressBarHandle::new(10);
    cleared.finish_and_clear();
    assert_eq!(cleared.snapshot().status, TrackStatus::Success);
}

// ---- prefix_components_from_str tests (Phase 2) -----------------------

#[test]
fn prefix_components_from_str_tool_name_only() {
    let result = super::super::inner::prefix_components_from_str("wget");
    assert_eq!(result.tool_name, "wget");
    assert_eq!(result.marker.len(), 0, "a bare tool name carries no status marker");
    assert_eq!(result.version.len(), 0, "a bare tool name carries no version");
    assert_eq!(result.phase.len(), 0, "a bare tool name carries no phase tag");
    assert_eq!(result.count.len(), 0, "a bare tool name carries no count");
    assert_eq!(result.total.len(), 0, "a bare tool name carries no total");
}

#[test]
fn prefix_components_from_str_all_fields() {
    let result = super::super::inner::prefix_components_from_str("yt-dlp 2024.12.20 [fch] 2/5");
    assert_eq!(result.tool_name, "yt-dlp");
    assert_eq!(result.version, "2024.12.20");
    assert_eq!(result.phase, "fch");
    assert_eq!(result.count, "2");
    assert_eq!(result.total, "5");
}

#[test]
fn prefix_components_from_str_multiword_no_bracket() {
    // No-bracket labels with multiple words keep the whole string as
    // tool_name (regression: previously only the first token was kept).
    let result = super::super::inner::prefix_components_from_str("syncing tools");
    assert_eq!(result.tool_name, "syncing tools");
    assert_eq!(result.version.len(), 0, "a multi-word label without a bracket carries no version");
    assert_eq!(result.phase.len(), 0, "a multi-word label without a bracket carries no phase tag");
    assert_eq!(result.count.len(), 0, "a multi-word label without a bracket carries no count");
    assert_eq!(result.total.len(), 0, "a multi-word label without a bracket carries no total");
}

#[test]
fn prefix_components_from_str_multiword_with_count_total() {
    // A trailing count/total token after a multi-word tool name is split
    // off; the rest of the string stays the tool name.
    let result = super::super::inner::prefix_components_from_str("syncing tools 2/5");
    assert_eq!(result.tool_name, "syncing tools");
    assert_eq!(
        result.version.len(),
        0,
        "a trailing count/total token does not turn the leading words into a version"
    );
    assert_eq!(
        result.phase.len(),
        0,
        "a trailing count/total token does not turn the leading words into a phase tag"
    );
    assert_eq!(result.count, "2");
    assert_eq!(result.total, "5");
}

#[test]
fn prefix_components_from_str_keeps_no_bracket_trailing_nonslash_word() {
    // A trailing word without `/` is NOT a count/total token — the whole
    // string remains the tool name.
    let result = super::super::inner::prefix_components_from_str("materializing files");
    assert_eq!(result.tool_name, "materializing files");
    assert_eq!(result.version.len(), 0, "a trailing non-slash word does not become a version");
    assert_eq!(result.phase.len(), 0, "a trailing non-slash word does not become a phase tag");
    assert_eq!(result.count.len(), 0, "a trailing non-slash word does not become a count");
    assert_eq!(result.total.len(), 0, "a trailing non-slash word does not become a total");
}

#[test]
fn shared_state_parses_label_into_components() {
    // add_bar labels must be parsed into PrefixComponents at construction
    // (regression: previously the entire label was stored as tool_name,
    // so semantic truncation chopped `[res]` off resolve bars).
    let h = ProgressBarHandle::with_label(100, "ffmpeg autobuild-2026-07-31 [res]");
    let snap = h.snapshot();
    assert_eq!(snap.prefix_components.tool_name, "ffmpeg");
    assert_eq!(snap.prefix_components.version, "autobuild-2026-07-31");
    assert_eq!(snap.prefix_components.phase, "res");
    assert_eq!(snap.prefix_components.count.len(), 0, "a bracketed phase label carries no count");
    assert_eq!(snap.prefix_components.total.len(), 0, "a bracketed phase label carries no total");

    let h = ProgressBarHandle::with_label(100, "syncing tools");
    let snap = h.snapshot();
    assert_eq!(snap.prefix_components.tool_name, "syncing tools");

    let h = ProgressBarHandle::with_label(100, "");
    let snap = h.snapshot();
    assert_eq!(
        snap.prefix_components.tool_name.len(),
        0,
        "an empty label parses to an empty tool name"
    );
    assert_eq!(
        snap.prefix_components.version.len(),
        0,
        "an empty label parses to an empty version"
    );
    assert_eq!(
        snap.prefix_components.phase.len(),
        0,
        "an empty label parses to an empty phase tag"
    );
}

#[test]
fn truncate_parsed_resolve_label_preserves_phase() {
    // The user-reported symptom: a long resolve label truncated to the
    // prefix budget must shrink the version first and keep `[res]`.
    let parts =
        super::super::inner::prefix_components_from_str("ffmpeg autobuild-2026-07-31 [res]");
    let result = super::super::inner::semantic_truncate_prefix(&parts, 26);
    assert_eq!(result.tool_name, "ffmpeg");
    assert_eq!(result.version, "autobuild-202");
    assert_eq!(result.phase, "res");
    assert_eq!(result.count.len(), 0, "truncation leaves a phase-only label with no count");
    assert_eq!(result.total.len(), 0, "truncation leaves a phase-only label with no total");
}

// ---- semantic_truncate_prefix tests (Phase 2) -----------------------

fn prefix_parts_wget() -> super::super::inner::PrefixComponents {
    super::super::inner::PrefixComponents {
        marker: String::new(),
        tool_name: "wget".into(),
        version: "1.2.3".into(),
        phase: "fch".into(),
        count: "2".into(),
        total: "5".into(),
    }
}

#[test]
fn semantic_truncate_prefix_fits_removes_and_shrinks_in_order() {
    let full = prefix_parts_wget();
    for (width, expected, label) in [
        (30usize, "\x1b[0mwget 1.2.3 [fch] 2/5", "already fits"),
        (17, "\x1b[0mwget 1. [fch] 2/5", "version shortened progressively"),
        (15, "\x1b[0mwget [fch] 2/5", "version fully removed"),
        (12, "\x1b[0mwget [fch]", "count/total removed atomically, not a partial pair"),
        (11, "\x1b[0mwget [fch]", "version and count/total removed"),
        (8, "\x1b[0mwget", "phase removed atomically, no partial bracket"),
        (4, "\x1b[0mwget", "tool name survives after version/count/phase removal"),
        (2, "\x1b[0mwg", "tool name shrinks progressively"),
    ] {
        let result = super::super::inner::semantic_truncate_prefix(&full, width);
        assert_eq!(render_prefix(&result), expected, "width {width}: {label}");
    }

    // A multi-word tool name cut just after its space keeps no trailing space.
    let multi = super::super::inner::PrefixComponents {
        tool_name: "syncing tools".into(),
        ..Default::default()
    };
    let result = super::super::inner::semantic_truncate_prefix(&multi, 8);
    assert_eq!(result.tool_name, "syncing", "multi-word shrink drops trailing space");

    // Empty prefix stays empty.
    let empty = super::super::inner::PrefixComponents::default();
    assert_eq!(
        render_prefix(&super::super::inner::semantic_truncate_prefix(&empty, 30)),
        "\x1b[0m"
    );

    // Long version shrinks before other components are touched.
    let long_version = super::super::inner::PrefixComponents {
        marker: String::new(),
        tool_name: "ffmpeg".into(),
        version: "autobuild-2026-07-31".into(),
        phase: "res".into(),
        count: "2".into(),
        total: "2".into(),
    };
    assert_eq!(
        render_prefix(&super::super::inner::semantic_truncate_prefix(&long_version, 30)),
        "\x1b[0mffmpeg autobuild-202 [res] 2/2",
        "long version shrinks first, no mangled suffix"
    );
    assert_eq!(
        render_prefix(&super::super::inner::semantic_truncate_prefix(&long_version, 8)),
        "\x1b[0mffmpeg",
        "all optional components dropped"
    );
}

#[test]
fn semantic_truncate_prefix_marker_removed_before_tool_name() {
    use super::super::TrackStatus;
    use super::super::inner::{
        PrefixComponents, render_prefix_components, semantic_truncate_prefix,
    };

    // Marker is truncatable data: dropped before the tool name shrinks.
    let parts = PrefixComponents {
        marker: "F".into(),
        tool_name: "wget".into(),
        version: String::new(),
        phase: "fch".into(),
        count: "0".into(),
        total: "1".into(),
    };
    let result = semantic_truncate_prefix(&parts, 7);
    assert!(result.marker.is_empty(), "marker removed before tool name");
    assert_eq!(render_prefix(&result), "\x1b[0mwget", "tool name intact after marker removal");
    let result = semantic_truncate_prefix(&parts, 3);
    assert_eq!(render_prefix(&result), "\x1b[0mwge", "marker dropped before tool shrank");

    // Marker preserved when it fits.
    let result = semantic_truncate_prefix(&parts, 9);
    assert_eq!(
        render_prefix_components(&result, TrackStatus::Failed),
        "\x1b[0m\x1b[31m[F]\x1b[0m wget",
        "marker preserved when it fits"
    );

    // Marker removed to fit effective width.
    let result = semantic_truncate_prefix(&parts, 4);
    assert_eq!(
        render_prefix_components(&result, TrackStatus::Failed),
        "\x1b[0mwget",
        "marker removed to fit effective width"
    );
}

/// Truncating an already truncated prefix at the same width must return it
/// unchanged, and that holds at every width on the ladder, including the
/// degenerate ones below a single component.
///
/// This is the idempotence half of the truncator's contract: it is a pure
/// `&`-borrowed function, so it has no state to leave behind, and a second
/// pass over its own output is the one shape a repeat call can take.
#[test]
fn semantic_truncate_prefix_is_idempotent() {
    let parts = prefix_parts_wget();
    for width in 0..=24 {
        let once = super::super::inner::semantic_truncate_prefix(&parts, width);
        let twice = super::super::inner::semantic_truncate_prefix(&once, width);
        assert_eq!(
            render_prefix(&twice),
            render_prefix(&once),
            "second truncation at width {width} changed the prefix"
        );
        assert!(
            super::super::inner::visible_width(&render_prefix(&once)) <= width,
            "truncation at width {width} left the prefix over budget: {:?}",
            render_prefix(&once)
        );
    }
}

// ---- semantic_truncate_suffix tests (Phase 1) -----------------------

/// Canonical test parts: auto components (32 visible) + custom (10).
fn suffix_parts_full() -> SuffixComponents {
    SuffixComponents {
        count: "2".into(),
        total: "5".into(),
        elapsed: "0:00:05".into(),
        finalizing: false,
        rate: Some("12.3 MiB/s".into()),
        eta: Some("[0:00:02]".into()),
        custom: "cached (1)".into(),
    }
}

/// Render truncated parts with the child-bar color code like production.
pub(crate) fn render_suffix(parts: &SuffixComponents) -> String {
    super::super::inner::render_suffix_components(parts, "33")
}

#[test]
fn semantic_truncate_suffix_removes_components_in_order() {
    let full = suffix_parts_full();
    for (width, expected, label) in [
        (
            100usize,
            "\u{1b}[33m2/5\u{1b}[0m 0:00:05 12.3 MiB/s [0:00:02] cached (1)",
            "full suffix fits",
        ),
        (38, "\u{1b}[33m2/5\u{1b}[0m 0:00:05 12.3 MiB/s [0:00:02] cache", "custom shrinks first"),
        (32, "\u{1b}[33m2/5\u{1b}[0m 0:00:05 12.3 MiB/s [0:00:02]", "custom fully removed"),
        (30, "\u{1b}[33m2/5\u{1b}[0m 0:00:05 12.3 MiB/s", "eta removed"),
        (20, "\u{1b}[33m2/5\u{1b}[0m 0:00:05", "rate removed"),
        (3, "\u{1b}[33m2/5\u{1b}[0m", "elapsed removed, count/total remains"),
        (2, "", "count/total removed atomically, no partial pair"),
    ] {
        let result = super::super::inner::semantic_truncate_suffix(&full, width);
        assert_eq!(render_suffix(&result), expected, "width {width}: {label}");
    }

    // Auto components still remove in order when there is no custom field.
    let no_custom = SuffixComponents {
        count: "2".into(),
        total: "5".into(),
        elapsed: "0:00:05".into(),
        rate: None,
        eta: None,
        custom: String::new(),
        finalizing: false,
    };
    assert_eq!(
        render_suffix(&super::super::inner::semantic_truncate_suffix(&no_custom, 10)),
        "\u{1b}[33m2/5\u{1b}[0m",
        "elapsed removed without custom"
    );

    // Empty stays empty; custom-only renders after an empty auto side.
    assert_eq!(
        render_suffix(&super::super::inner::semantic_truncate_suffix(
            &SuffixComponents::default(),
            30
        )),
        ""
    );
    let custom_only = SuffixComponents { custom: "custom".into(), ..Default::default() };
    assert_eq!(
        render_suffix(&super::super::inner::semantic_truncate_suffix(&custom_only, 10)),
        "custom"
    );
}

/// Truncating an already truncated suffix at the same width must return it
/// unchanged, and that holds at every width on the ladder, including the
/// widths where the auto fields go.
///
/// This is the idempotence half of the truncator's contract: it is a pure
/// `&`-borrowed function, so it has no state to leave behind, and a second
/// pass over its own output is the one shape a repeat call can take.
#[test]
fn semantic_truncate_suffix_is_idempotent() {
    let parts = suffix_parts_full();
    for width in 0..=43 {
        let once = super::super::inner::semantic_truncate_suffix(&parts, width);
        let twice = super::super::inner::semantic_truncate_suffix(&once, width);
        assert_eq!(
            render_suffix(&twice),
            render_suffix(&once),
            "second truncation at width {width} changed the suffix"
        );
        assert!(
            super::super::inner::visible_width(&render_suffix(&once)) <= width,
            "truncation at width {width} left the suffix over budget: {:?}",
            render_suffix(&once)
        );
    }
}

#[test]
fn render_suffix_components_with_rate() {
    // rate present, no eta
    let parts = SuffixComponents {
        count: "0".into(),
        total: "5".into(),
        elapsed: "0s".into(),
        rate: Some("0/d".into()),
        eta: None,
        custom: String::new(),
        finalizing: false,
    };
    let result = super::super::inner::render_suffix_components(&parts, "33");
    assert_eq!(result, "\u{1b}[33m0/5\u{1b}[0m 0s 0/d");
    assert!(result.ends_with("0s 0/d"), "expected elapsed then rate at end: {result:?}");
}

#[test]
fn render_suffix_components_with_rate_and_eta() {
    // rate + eta
    let parts = SuffixComponents {
        count: "0".into(),
        total: "5".into(),
        elapsed: "0s".into(),
        rate: Some("0/d".into()),
        eta: Some("5s".into()),
        custom: String::new(),
        finalizing: false,
    };
    let result = super::super::inner::render_suffix_components(&parts, "33");
    assert_eq!(result, "\u{1b}[33m0/5\u{1b}[0m 0s 0/d 5s");
    assert!(result.ends_with("0s 0/d 5s"), "expected elapsed rate eta at end: {result:?}");
}

#[test]
fn render_suffix_components_different_color_codes() {
    for (code, status_name) in [("31", "failed"), ("33", "child"), ("35", "overall")] {
        let parts = SuffixComponents {
            count: "1".into(),
            total: "2".into(),
            elapsed: "3s".into(),
            rate: Some("0/d".into()),
            eta: None,
            custom: String::new(),
            finalizing: false,
        };
        let result = super::super::inner::render_suffix_components(&parts, code);
        assert!(
            result.contains(&format!("\x1b[{code}m")),
            "{status_name} should use code {code}: {result:?}"
        );
        assert!(result.contains("1/2"), "{status_name} count/total absent: {result:?}");
    }
}

#[test]
fn render_suffix_components_eta_suppressed_without_rate() {
    // Historical build_right_msg guard: eta renders only when rate is present.
    let parts = SuffixComponents {
        count: "0".into(),
        total: "5".into(),
        elapsed: "0s".into(),
        rate: None,
        eta: Some("5s".into()),
        custom: String::new(),
        finalizing: false,
    };
    let result = super::super::inner::render_suffix_components(&parts, "33");
    assert_eq!(result, "\u{1b}[33m0/5\u{1b}[0m 0s", "eta suppressed without rate");
}

#[test]
fn render_suffix_components_custom_appended() {
    let parts = SuffixComponents {
        count: "0".into(),
        total: "5".into(),
        elapsed: "0s".into(),
        rate: Some("0/d".into()),
        eta: None,
        custom: "cached (1)".into(),
        finalizing: false,
    };
    let result = super::super::inner::render_suffix_components(&parts, "33");
    assert_eq!(result, "\u{1b}[33m0/5\u{1b}[0m 0s 0/d cached (1)", "custom appended");
}

//! One reconcile pass over a seeded two-tool cache: per-tool bars and repeat-run determinism.

use crate::config::ToolRequirement;
use crate::example_isolation::lock_process_env;
use mediapm_utils::progress::ProgressTerminal;
use mediapm_utils::progress::recording::{
    BarId, ProgressOp, RecordedProgressOp, RecordingProgressTracker,
};
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use super::*;

/// Seeds a user-level download cache with yt-dlp metadata (tag+hash) and
/// payloads for both yt-dlp and media-tagger.
///
/// Returns the cache root path. The `Cache` handle is stopped with
/// [`Cache::shutdown`] before return, so the store is released and the
/// caller's `TempDir` can be removed without a prune pass writing into it;
/// the caller keeps the `TempDir` alive so the data persists.
///
/// yt-dlp metadata is seeded so resolution stays cache-only. Payloads for both
/// tools are seeded at their release URLs so the fallback-chain Fetch candidate
/// succeeds without network (the chain tries local candidates first, then the
/// release URL, then debug Actions artifact, then the optional generator).
///
/// Returns the total number of yt-dlp payload bytes seeded, so a caller can
/// assert the yt-dlp fetch row's final fill against the bytes actually served.
async fn seed_two_tool_cache(cache_root: &std::path::Path) -> u64 {
    let cache =
        Cache::open(cache_root, &CacheTtls::default().domains()).await.expect("test cache opens");

    // Metadata: yt-dlp tag resolution served from cache (no GitHub API).
    let tag = YT_DLP_SEEDED_TAG;
    let hash = YT_DLP_SEEDED_COMMIT;
    let api_key = format!(
        "{}/repos/yt-dlp/yt-dlp/releases/latest",
        crate::tools::provider::github_api_base()
    );
    cache.store_bytes("tool_metadata", &api_key, format!("{tag}\n{hash}").as_bytes()).await;

    // Payloads: three plain binaries at the REWRITTEN release URLs.
    // `fetch_tool_sources` consults the cache by final URL, so seeding
    // these exact keys makes the run network-free. The keys are built from
    // the same base the provider builds its URLs from, so a seam-redirected
    // run seeds the URLs that run will look up.
    let mut payload_bytes = 0u64;
    for (filename, payload) in &[
        ("yt-dlp.exe", &b"fake yt-dlp windows binary"[..]),
        ("yt-dlp_macos", &b"fake yt-dlp macos binary"[..]),
        ("yt-dlp_linux", &b"fake yt-dlp linux binary"[..]),
    ] {
        payload_bytes += payload.len() as u64;
        let url = format!(
            "{}/yt-dlp/yt-dlp/releases/download/{tag}/{filename}",
            crate::tools::provider::github_download_base()
        );
        cache.store_bytes("tools", &url, payload).await;
    }
    // Media-tagger is resolved through the generic fallback chain (local sibling,
    // exact-version release, debug Actions artifact, optional generator). Seed the
    // release URLs so the Fetch candidate is served from cache without network.
    let mediapm_release = format!(
        "{}/polyipseity/mediapm/releases/download/v{}",
        crate::tools::provider::github_download_base(),
        env!("CARGO_PKG_VERSION"),
    );
    for platform in mediapm_platforms::PLATFORMS {
        let url = format!("{mediapm_release}/{}", platform.release_name());
        cache.store_bytes("tools", &url, b"fake mediapm self-binary").await;
    }
    // The stop has to be observed before this returns: dropping the handle
    // only requests it, and the caller's TempDir outlives this call, so a
    // prune pass could write the index after that directory is removed.
    cache.shutdown().await;
    payload_bytes
}

/// Asserts the overall `syncing tools` bar ended the run at its total (spec AC3).
///
/// The overall row is located by its `AddBar` label and advances are summed
/// on that row only, so no op recorded against a per-tool phase row can ever
/// count toward the overall position — phase-bar work must not be able to
/// fake the overall success this asserts, whatever ops those bars emit today
/// or gain later. `expected_entries` is the entry count the fixture
/// configured: the total must equal it, and the position must equal the
/// total, or a fetched-only sync froze below its own bar.
fn assert_overall_position_reaches_total(
    tracker: &RecordingProgressTracker,
    expected_entries: u64,
) {
    let recorded = tracker.recorded();
    let (overall_bar, overall_total) = recorded
        .iter()
        .find_map(|entry| match &entry.op {
            ProgressOp::AddBar { label, total } if label == "syncing tools" => {
                Some((entry.bar, *total))
            }
            _ => None,
        })
        .expect("the overall bar must be registered through the tracker");
    assert_eq!(
        overall_total, expected_entries,
        "the overall total must be the configured entry count"
    );
    let position: u64 = recorded
        .iter()
        .filter(|entry| entry.bar == overall_bar)
        .filter_map(|entry| match &entry.op {
            ProgressOp::Advance { delta } => Some(*delta),
            _ => None,
        })
        .sum();
    assert_eq!(
        position, overall_total,
        "a fetched-only sync must advance the overall bar to its total once every entry \
         terminates; got {recorded:?}"
    );
}

/// Replays the ops recorded for `bar` and returns
/// `(added_total, final_total, final_position, set_total_count)`.
///
/// The row's fill never recedes. Its total is provider-reported and may be
/// reconciled downward from an initial hint to the measured value, so this
/// replay does not require monotonic totals. `added_total` is the denominator
/// the row was born with, and the two finals are what its last op left behind.
fn replay_bar(ops: &[RecordedProgressOp], bar: BarId) -> (u64, u64, u64, u64) {
    let mut added_total = None;
    let mut total = 0u64;
    let mut position = 0u64;
    let mut set_total_count = 0u64;
    for entry in ops.iter().filter(|entry| entry.bar == bar) {
        match &entry.op {
            ProgressOp::AddBar { total: added, .. } => {
                added_total = Some(*added);
                total = *added;
            }
            ProgressOp::SetTotal { total: next } => {
                set_total_count += 1;
                total = *next;
            }
            ProgressOp::SetPosition { pos } => {
                assert!(*pos >= position, "the bar fill receded: {pos} < {position}");
                position = *pos;
            }
            _ => {}
        }
    }
    (added_total.expect("the bar was added"), total, position, set_total_count)
}

/// Asserts the fetch row's contract against the bytes the fixture served.
///
/// The row opens on the providers' soft size hints, then reconciles to the
/// provider-reported measured total (which may shrink from the hint). The fill
/// never recedes, and the final total/position must equal the measured served
/// bytes with position <= total.
fn assert_fetch_bar_contract(recorded: &[RecordedProgressOp], tool_name: &str, served_bytes: u64) {
    let fetch_bar = recorded
        .iter()
        .find_map(|entry| match &entry.op {
            ProgressOp::AddBar { label, .. }
                if label.starts_with(tool_name) && label.ends_with("[fch]") =>
            {
                Some(entry.bar)
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("the {tool_name} fetch row was added"));
    let (hint_total, final_total, final_position, set_total_count) =
        replay_bar(recorded, fetch_bar);
    assert!(
        set_total_count > 0,
        "the {tool_name} fetch row never re-set its total, so the replay saw no reconciliation"
    );
    assert!(hint_total > 0, "the {tool_name} fetch row opens on the providers' size hints, got 0");
    assert_eq!(
        final_total, served_bytes,
        "the {tool_name} fetch row total must reconcile to the measured served bytes"
    );
    assert_eq!(
        final_position, served_bytes,
        "the {tool_name} fetch fill must land on the bytes the cache served"
    );
    assert!(
        final_position <= final_total,
        "the {tool_name} fetch fill cannot exceed its total: {final_position} > {final_total}"
    );
}

/// Verifies that the parallel provisioning driver creates the correct
/// per-tool bars regardless of completion order. The assertion is a
/// **sorted multiset** of `(tool_id, phase)` pairs extracted from every
/// `AddBar` label — order-free by construction.
///
/// Two tools: yt-dlp (seeded metadata + payloads) and media-tagger (a mediapm
/// self-binary resolved through the generic fallback chain). Both take the
/// provisioning path (empty `MediaPmState` defeats both skip checks) and both
/// produce four provider phase bars — `[res]`, `[fch]`, `[pro]`, `[cas]`.
/// The overall bar adds 1.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "integration-style test keeps setup/assertions in one flow"
)]
async fn sync_multi_tool_per_tool_bars_are_order_independent() {
    let _env = lock_process_env();
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root_tmp = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    let tracker = RecordingProgressTracker::new();
    let state = MediaPmState::default();

    // Seed the cache with yt-dlp metadata + payloads. The returned byte count
    // is what the fetch row's fill must land on.
    let served_bytes = seed_two_tool_cache(cache_root_tmp.path()).await;
    // Cache handle dropped inside the fixture — directory lock released.

    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");

    // desired_tools: yt-dlp (needs cache seed) + media-tagger (offline).
    // Both use Latest so neither skip-check fires (empty state).
    let mut desired_tools = BTreeMap::new();
    desired_tools.insert(
        "yt-dlp".to_string(),
        serde_json::to_value(ToolRequirement {
            version_spec: mediapm_utils::Value::Raw::Stated(ConfigVersionSpec::Latest),
            ..Default::default()
        })
        .unwrap(),
    );
    desired_tools.insert(
        "media-tagger".to_string(),
        serde_json::to_value(ToolRequirement {
            version_spec: mediapm_utils::Value::Raw::Stated(ConfigVersionSpec::Latest),
            ..Default::default()
        })
        .unwrap(),
    );

    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &desired_tools,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root_tmp.path()),
        &tracker,
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);

    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());

    let ops = tracker.ops();

    // --- overall bar ---
    let add_bars: Vec<&ProgressOp> =
        ops.iter().filter(|op| matches!(op, ProgressOp::AddBar { .. })).collect();
    assert_eq!(
        add_bars.len(),
        1 + 4 + 4,
        "expected 1 overall + 4 bars per fetched-provider tool (yt-dlp, media-tagger) = 9, got {}",
        add_bars.len()
    );
    // The overall row opens the screen and counts entries, not bars: two tools
    // are synced, the overall bar is the third bar's worth of screen space.
    // Reading its total from the op is what ties the count to the fixture
    // instead of to a number the phase multiset below could absorb.
    let ProgressOp::AddBar { label, total } = add_bars[0] else {
        panic!("the first AddBar must be the overall row, got {:?}", add_bars[0])
    };
    assert_eq!(label, "syncing tools", "the overall row is created first");
    assert_eq!(*total, 2, "the overall total is the entry count, not the bar count");

    // --- extract (tool_id, phase) from each phase AddBar label ---
    let mut observed: Vec<(String, String)> = vec![("tools".to_string(), "overall".to_string())];
    for op in &add_bars[1..] {
        let ProgressOp::AddBar { label, .. } = op else {
            unreachable!("the vector holds AddBar ops only")
        };
        // Labels: "yt-dlp <ver> [res]". The phase tag is the last token, and
        // it must be bracketed: an untagged label is a malformed row, not an
        // overall row, so it fails rather than defaulting.
        let (tool_id, rest) = label
            .split_once(' ')
            .unwrap_or_else(|| panic!("a phase bar reads tool id then fields: {label}"));
        let tag = rest.rsplit_once(' ').map_or(rest, |(_, tag)| tag);
        let phase = tag
            .strip_prefix('[')
            .and_then(|tag| tag.strip_suffix(']'))
            .unwrap_or_else(|| panic!("a phase bar ends with a bracketed tag: {label}"));
        observed.push((tool_id.to_string(), phase.to_string()));
    }
    observed.sort();

    let mut expected: Vec<(String, String)> = vec![
        ("tools".to_string(), "overall".to_string()),
        ("media-tagger".to_string(), "res".to_string()),
        ("media-tagger".to_string(), "fch".to_string()),
        ("media-tagger".to_string(), "pro".to_string()),
        ("media-tagger".to_string(), "cas".to_string()),
        ("yt-dlp".to_string(), "res".to_string()),
        ("yt-dlp".to_string(), "fch".to_string()),
        ("yt-dlp".to_string(), "pro".to_string()),
        ("yt-dlp".to_string(), "cas".to_string()),
    ];
    expected.sort();

    assert_eq!(
        observed, expected,
        "sorted (tool_id, phase) multiset mismatch — order-independence violated"
    );

    // --- bar totals: [pro] opens on the item count, [fch] on the size hints ---
    // Both tools are fetched-provider entries now; yt-dlp has 3 plain-binary sources.
    for op in &add_bars {
        if let ProgressOp::AddBar { label, total } = op
            && label.ends_with("[pro]")
        {
            assert!(
                label.starts_with("yt-dlp") || label.starts_with("media-tagger"),
                "only fetched-provider tools draw process bars, got {label}"
            );
            if label.starts_with("yt-dlp") {
                assert_eq!(
                    *total, 3,
                    "{label}: one process item per plain-binary source, got {total}"
                );
            }
        }
    }

    // The fetch row opens on the providers' soft size hints, then reconciles
    // to the provider-reported measured total (which may shrink from the
    // hint). The fill never recedes, and the final total/position land on the
    // measured served bytes.
    assert_fetch_bar_contract(&tracker.recorded(), "yt-dlp", served_bytes);

    assert_cas_bar_totals_the_payload(&tracker, "yt-dlp", served_bytes);

    // --- overall position reaches total (spec AC3, fetched-only success) ---
    // Both entries took the `Resolved` path (seeded cache, no network): the
    // pool must have counted each one, or the row freezes at 0 under finished
    // children — the `0/7` symptom this rule exists for.
    assert_overall_position_reaches_total(&tracker, 2);
}

/// The `[cas]` row's recorded total is the payload bytes the import consumed.
///
/// The row is created with total 0 beside its siblings and sized once the CAS
/// item knows how many bytes the import will consume. Reading the last total it
/// recorded ties the visible denominator to the bytes actually served.
fn assert_cas_bar_totals_the_payload(
    tracker: &RecordingProgressTracker,
    tool_name: &str,
    served_bytes: u64,
) {
    let recorded = tracker.recorded();
    let cas_bar = recorded
        .iter()
        .find_map(|entry| match &entry.op {
            ProgressOp::AddBar { label, .. }
                if label.starts_with(tool_name) && label.ends_with("[cas]") =>
            {
                Some(entry.bar)
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("the {tool_name} pipeline draws a [cas] row"));
    let cas_total = recorded
        .iter()
        .filter(|entry| entry.bar == cas_bar)
        .filter_map(|entry| match entry.op {
            ProgressOp::SetTotal { total } => Some(total),
            _ => None,
        })
        .max()
        .expect("the [cas] row is sized before its import finishes");
    assert_eq!(
        cas_total, served_bytes,
        "the {tool_name} [cas] row totals the payload bytes the import consumed"
    );
}

/// Every per-tool phase bar carries the tool id and the phase tag, with the
/// version between them when the provider reported one.
///
/// The three fields reach the bar as `PrefixComponents` rather than as one
/// rendered string, so what the row reads is the renderer's joining of them:
/// the tool id first, then the version, then the bracketed phase. The
/// version is legitimately absent for a tool whose provider reports none,
/// which is why this asserts the two segments on either side of it rather
/// than a fixed three-part label.
///
/// The fixture is the same two tools the order-independence test seeds.
/// Both are fetched-provider entries (yt-dlp via seeded metadata/payloads,
/// media-tagger via the generic fallback chain), so each draws `[res]`,
/// `[fch]`, `[pro]`, and `[cas]`.
#[tokio::test]
async fn per_tool_phase_bars_carry_the_version_between_the_tool_and_the_phase() {
    let _env = lock_process_env();
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root_tmp = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    let tracker = RecordingProgressTracker::new();
    let state = MediaPmState::default();

    seed_two_tool_cache(cache_root_tmp.path()).await;

    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");

    let mut desired_tools = BTreeMap::new();
    for tool in ["yt-dlp", "media-tagger"] {
        desired_tools.insert(
            tool.to_string(),
            serde_json::to_value(ToolRequirement {
                version_spec: mediapm_utils::Value::Raw::Stated(ConfigVersionSpec::Latest),
                ..Default::default()
            })
            .unwrap(),
        );
    }

    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &desired_tools,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root_tmp.path()),
        &tracker,
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);
    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());

    // The final prefix of every phase row, keyed by bar identity. The resolve
    // row is created before its lookup, so its `AddBar` carries the tool id and
    // the phase tag but no version; the resolved version arrives as a later
    // prefix update on the same bar. Fetch and process rows are labelled at
    // creation. A `[res]` row that never received a version is therefore a
    // placeholder that outlived its resolve, which is what this test fails on.
    let mut rows: BTreeMap<BarId, (String, String, String)> = BTreeMap::new();
    for entry in tracker.recorded() {
        match &entry.op {
            ProgressOp::AddBar { label, .. }
                if label.ends_with(']')
                    && !label.starts_with("syncing")
                    && !label.starts_with("pruning") =>
            {
                let (tool, rest) = label
                    .split_once(' ')
                    .unwrap_or_else(|| panic!("a phase bar reads tool id then phase: {label}"));
                let tag = rest.rsplit_once(' ').map_or(rest, |(_, tag)| tag);
                let version = rest.strip_suffix(tag).unwrap_or_default().trim();
                let phase = tag
                    .strip_prefix('[')
                    .and_then(|tag| tag.strip_suffix(']'))
                    .unwrap_or_else(|| panic!("the phase tag is bracketed: {label}"));
                rows.insert(entry.bar, (tool.to_string(), version.to_string(), phase.to_string()));
            }
            ProgressOp::SetPrefixComponents { tool_name, version, phase, .. } => {
                if let Some(row) = rows.get_mut(&entry.bar) {
                    row.0.clone_from(tool_name);
                    row.1.clone_from(version);
                    row.2.clone_from(phase);
                }
            }
            _ => {}
        }
    }
    assert_eq!(
        rows.len(),
        8,
        "both fetched-provider tools draw four provider phase bars each: {rows:?}"
    );

    // Each fetched-provider tool reports a version (yt-dlp from seeded metadata,
    // media-tagger from the mediapm build identity). Pinning the exact version
    // strings would fail whenever a resolved `Latest` moved to a new content hash,
    // which is not what this row is about: the row asks that the segment be
    // present at all. So the shape is checked, and the segment is checked for
    // being non-empty, which is the part the order-independent test discarded.
    let mut seen: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for (tool, version, phase) in rows.values() {
        assert!(
            !version.is_empty(),
            "the version segment between the tool id and the phase must not be empty: {tool} [{phase}]"
        );
        assert!(
            matches!(phase.as_str(), "res" | "fch" | "pro" | "cas"),
            "the tail is a phase tag, not a version: {tool} {version} [{phase}]"
        );
        seen.entry(tool.as_str()).or_default().insert(phase.as_str());
    }

    assert_eq!(seen.len(), 2, "both fetched-provider tools draw phase bars: {seen:?}");
    for (tool, phases) in &seen {
        let expected: BTreeSet<&str> = ["cas", "fch", "pro", "res"].into_iter().collect();
        assert_eq!(phases, &expected, "{tool} drew the bars its payload admits: {phases:?}");
    }
}

/// Every fetched-provider entry shows its `[res]` row before the resolve
/// future can have completed.
///
/// The version is only known once the lookup returns, so a row registered with
/// the tool id and the phase tag but no version is proof that the placeholder
/// was created before the resolve finished. Both tools are fetched-provider
/// entries in this fixture (yt-dlp and media-tagger via the fallback chain).
#[tokio::test]
async fn every_fetched_tool_shows_its_resolve_row_before_the_version_exists() {
    let _env = lock_process_env();
    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root_tmp = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    let tracker = RecordingProgressTracker::new();
    let state = MediaPmState::default();

    seed_two_tool_cache(cache_root_tmp.path()).await;
    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");

    let mut desired_tools = BTreeMap::new();
    for tool in ["yt-dlp", "media-tagger"] {
        desired_tools.insert(
            tool.to_string(),
            serde_json::to_value(ToolRequirement {
                version_spec: mediapm_utils::Value::Raw::Stated(ConfigVersionSpec::Latest),
                ..Default::default()
            })
            .unwrap(),
        );
    }

    let result = reconcile_desired_tools(
        workspace_cas,
        &paths,
        TEST_SECRET_POLICY,
        &desired_tools,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache_root_tmp.path()),
        &tracker,
        None,
    )
    .await
    .map(ToolSyncOutcome::into_report);
    assert!(result.is_ok(), "reconcile_desired_tools failed: {:?}", result.err());

    let mut placeholders: BTreeSet<BarId> = BTreeSet::new();
    let mut placeholder_tools: BTreeSet<String> = BTreeSet::new();
    let mut filled: BTreeSet<BarId> = BTreeSet::new();
    for entry in tracker.recorded() {
        match &entry.op {
            ProgressOp::AddBar { label, .. } if label.ends_with("[res]") => {
                let tool = label
                    .strip_suffix(" [res]")
                    .unwrap_or_else(|| panic!("a resolve row ends with [res]: {label}"));
                assert!(
                    tool == "yt-dlp" || tool == "media-tagger",
                    "only fetched-provider entries draw a resolve row, and no version is known yet: {label}"
                );
                assert!(placeholders.insert(entry.bar), "one resolve row per entry");
                placeholder_tools.insert(tool.to_string());
            }
            ProgressOp::SetPrefixComponents { version, phase, .. } if phase == "res" => {
                assert!(!version.is_empty(), "a resolved row carries its version");
                filled.insert(entry.bar);
            }
            _ => {}
        }
    }
    assert_eq!(
        placeholder_tools,
        BTreeSet::from(["media-tagger".to_string(), "yt-dlp".to_string()]),
        "both fetched-provider entries draw a resolve row before the version exists"
    );
    assert_eq!(placeholders.len(), 2, "both fetched-provider entries draw a resolve row");
    assert_eq!(filled, placeholders, "every resolve placeholder is filled by its own resolve");
}

/// At job start every fetched tool already owns a rendered `[res]` row.
///
/// The row is created before the resolve lookup, so a frame taken while the
/// lookups are still in flight shows one child row per fetched tool, with no
/// version yet and an indeterminate bar. This is the rendered half of
/// [`every_fetched_tool_shows_its_resolve_row_before_the_version_exists`]; the
/// self-binary tool draws no row because its payload needs no provider.
#[test]
fn every_fetched_tool_row_is_visible_at_job_start() {
    let term = indicatif::InMemoryTerm::new(24, 100);
    let terminal = ProgressTerminal::builder()
        .with_term_like(Box::new(term.clone()))
        .with_pre_roll_capture(Box::new(indicatif::InMemoryTerm::new(24, 100)))
        .with_ticker_enabled(false)
        .capacity(4)
        .build();
    let screen = terminal.screen().build();
    // The overall bar counts tools, not bars: three fetched tools, and the
    // overall row is the fourth bar on the screen.
    let _overall = screen.add_bar(3, "syncing tools");
    // The rows provision_entry creates before its first resolve future is
    // polled, held unfilled to model the job-start frame. They come from the
    // screen's own child-bar constructor with the `[res]` prefix production
    // passes, so the frame is the one the real screen draws.
    let _rows: Vec<_> = ["ffmpeg", "deno", "yt-dlp"]
        .into_iter()
        .map(|tool| {
            let bar = screen.add_bar_with_prefix(
                0,
                &PrefixComponents {
                    tool_name: tool.to_string(),
                    phase: "res".to_string(),
                    ..Default::default()
                },
            );
            bar.set_animating(true);
            bar
        })
        .collect();

    screen.tick();
    let contents = term.contents();
    for tool in ["ffmpeg", "deno", "yt-dlp"] {
        assert!(
            contents.lines().any(|line| line.contains(&format!("{tool} [res]"))),
            "{tool} must have a visible resolve row before its lookup completes:\n{contents}"
        );
    }
    assert!(
        contents.lines().all(|line| !line.contains("[fch]") && !line.contains("[pro]")),
        "no fetch or process row exists before the resolve returns:\n{contents}"
    );
}

/// Parallel source fetch must be deterministic: running
/// `reconcile_desired_tools` twice with the same seeded cache must
/// produce identical generated-document bytes and bar-operation multisets.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the determinism contract is the comparison itself: both runs, the document-byte equality, and the bar-multiset equality must stay visible together so a future edit cannot quietly compare only one of the two artifacts"
)]
async fn sync_parallel_fetch_is_deterministic() {
    let _env = lock_process_env();
    let tmp1 = mediapm_utils::temp::output_dir().unwrap();
    let tmp2 = mediapm_utils::temp::output_dir().unwrap();
    let cache1 = mediapm_utils::temp::cache_dir().unwrap();
    let cache2 = mediapm_utils::temp::cache_dir().unwrap();

    let paths1 = MediaPmPaths::from_root(tmp1.path());
    let paths2 = MediaPmPaths::from_root(tmp2.path());

    // Seed both caches identically.
    seed_two_tool_cache(cache1.path()).await;
    seed_two_tool_cache(cache2.path()).await;

    let mut desired_tools = BTreeMap::new();
    desired_tools.insert(
        "yt-dlp".to_string(),
        serde_json::to_value(ToolRequirement {
            version_spec: mediapm_utils::Value::Raw::Stated(ConfigVersionSpec::Latest),
            ..Default::default()
        })
        .unwrap(),
    );
    desired_tools.insert(
        "media-tagger".to_string(),
        serde_json::to_value(ToolRequirement {
            version_spec: mediapm_utils::Value::Raw::Stated(ConfigVersionSpec::Latest),
            ..Default::default()
        })
        .unwrap(),
    );

    let state = MediaPmState::default();

    // --- Run 1 ---
    let cas1 = super::open_workspace_cas_store(&paths1).await.expect("open cas 1");
    let tracker1 = RecordingProgressTracker::new();
    reconcile_desired_tools(
        cas1,
        &paths1,
        TEST_SECRET_POLICY,
        &desired_tools,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache1.path()),
        &tracker1,
        None,
    )
    .await
    .expect("run 1 failed");

    // --- Run 2 ---
    let cas2 = super::open_workspace_cas_store(&paths2).await.expect("open cas 2");
    let tracker2 = RecordingProgressTracker::new();
    reconcile_desired_tools(
        cas2,
        &paths2,
        TEST_SECRET_POLICY,
        &desired_tools,
        &PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        None,
        &state,
        Some(cache2.path()),
        &tracker2,
        None,
    )
    .await
    .expect("run 2 failed");

    // --- Assert identical generated-doc bytes ---
    //
    // The document records workspace-specific runtime paths. The generated
    // document explicitizes effective values, so every resolved path under the
    // workspace differs between the two temp workspaces by construction.
    // Normalize workspace-specific paths, then compare the full document strictly.
    let doc1 = String::from_utf8(
        std::fs::read(&paths1.conductor_generated_ncl).expect("read generated doc 1"),
    )
    .expect("generated doc 1 is UTF-8");
    let doc2 = String::from_utf8(
        std::fs::read(&paths2.conductor_generated_ncl).expect("read generated doc 2"),
    )
    .expect("generated doc 2 is UTF-8");
    let normalize_workspace_paths = |doc: &str, paths: &crate::paths::MediaPmPaths| {
        let mut doc = doc.to_string();
        for root in [&paths.root_dir, &paths.runtime_root] {
            let root_str = root.to_string_lossy().to_string();
            let root_fwd = root_str.replace('\\', "/");
            let root_escaped = root_str.replace('\\', "\\\\");
            doc = doc.replace(&root_escaped, "<WORKSPACE_ROOT>");
            doc = doc.replace(&root_str, "<WORKSPACE_ROOT>");
            doc = doc.replace(&root_fwd, "<WORKSPACE_ROOT>");
        }
        doc
    };
    let doc1 = normalize_workspace_paths(&doc1, &paths1);
    let doc2 = normalize_workspace_paths(&doc2, &paths2);
    assert_eq!(
        doc1, doc2,
        "generated-doc content differs between runs after normalizing workspace paths"
    );

    // --- Assert identical bar-operation multisets ---
    let mut bars1: Vec<(String, String)> = tracker1
        .ops()
        .iter()
        .filter_map(|op| {
            if let ProgressOp::AddBar { label, .. } = op {
                let phase = label
                    .rsplit_once('[')
                    .and_then(|(_, rest)| rest.strip_suffix(']'))
                    .unwrap_or("overall")
                    .to_string();
                let tool_id = if phase == "overall" {
                    "tools".to_string()
                } else {
                    label.split_once(' ').map(|(id, _)| id.to_string()).unwrap_or_default()
                };
                Some((tool_id, phase))
            } else {
                None
            }
        })
        .collect();
    let mut bars2: Vec<(String, String)> = tracker2
        .ops()
        .iter()
        .filter_map(|op| {
            if let ProgressOp::AddBar { label, .. } = op {
                let phase = label
                    .rsplit_once('[')
                    .and_then(|(_, rest)| rest.strip_suffix(']'))
                    .unwrap_or("overall")
                    .to_string();
                let tool_id = if phase == "overall" {
                    "tools".to_string()
                } else {
                    label.split_once(' ').map(|(id, _)| id.to_string()).unwrap_or_default()
                };
                Some((tool_id, phase))
            } else {
                None
            }
        })
        .collect();
    bars1.sort();
    bars2.sort();
    assert_eq!(bars1, bars2, "bar-operation multisets differ between runs");
}

/// The tag and commit the seeded yt-dlp metadata entry answers with.
const YT_DLP_SEEDED_TAG: &str = "2025.07.15";
const YT_DLP_SEEDED_COMMIT: &str = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0";

/// `--recheck always` re-resolves but never bypasses the metadata cache: a
/// fresh entry answers with zero HTTP requests.
///
/// The recheck gate and the cache are orthogonal. A bypass would show up here
/// as one request to the mounted API route, because the entry is fresh and the
/// only reason to reach the network would be ignoring it.
#[tokio::test]
async fn recheck_always_serves_a_fresh_metadata_entry_without_a_request() {
    assert_always_recheck_serves_a_fresh_metadata_entry(
        ToolRecheck::AfterSeconds(86_400),
        Some(ToolRecheck::Always),
    )
    .await;
}

/// The configured `recheck = always` on the desired tool (no CLI override)
/// resolves even though a matching deployment record could be reused, and the
/// fresh metadata entry serves that resolve without HTTP.
///
/// This mirrors `tests_skip_path::recheck_always_resolves_despite_a_matching_record`:
/// a pre-saved document entry, a matching record in the state, and a pin the
/// record satisfies, so every reuse-permitting policy would skip. A dropped
/// config value therefore shows up as no resolve evidence (the `never`
/// behavior of the same fixture), not as a passing zero-HTTP assertion.
#[tokio::test]
async fn recheck_always_from_config_resolves_despite_a_matching_record() {
    assert_always_recheck_serves_a_fresh_metadata_entry(ToolRecheck::Always, None).await;
}

/// Shared body for the two `always` arms: a fresh metadata entry, every
/// payload seeded, a matching deployment record with its document entry, and
/// a mounted API route that counts any request.
///
/// `recheck_seconds` is the desired tool's configured policy and
/// `override_recheck` the CLI-level one, so one call site exercises each arm.
/// The record and document make the arms discriminate: if the arm's `always`
/// were dropped for a reuse-permitting policy, the pass would reuse the record
/// and report no resolve evidence.
#[allow(clippy::too_many_lines)]
async fn assert_always_recheck_serves_a_fresh_metadata_entry(
    recheck_seconds: ToolRecheck,
    override_recheck: Option<ToolRecheck>,
) {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use mediapm_conductor::tools::provider::VersionSpecFields;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    let _env = lock_process_env();
    let server = MockServer::start().await;
    let calls = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&calls);
    Mock::given(method("GET"))
        .and(path("/repos/yt-dlp/yt-dlp/releases/latest"))
        .respond_with(move |_request: &Request| {
            counter.fetch_add(1, Ordering::SeqCst);
            ResponseTemplate::new(500)
        })
        .mount(&server)
        .await;
    // SAFETY: the env lock the guard holds scopes this process-global seam to
    // this test, per the documented MEDIAPM_* mutation-scope rule.
    unsafe {
        std::env::set_var(crate::tools::provider::GITHUB_API_BASE_ENV, server.uri());
    }

    let tmp = mediapm_utils::temp::output_dir().unwrap();
    let cache_root_tmp = mediapm_utils::temp::cache_dir().unwrap();
    let paths = MediaPmPaths::from_root(tmp.path());
    // Seeds both the metadata answer (keyed by the server URL set above) and
    // every payload, so only a cache bypass could produce a request.
    seed_two_tool_cache(cache_root_tmp.path()).await;

    // The document entry and the record mirror the skip-path fixture: an empty
    // content map filed under the bare tool id, and a record that matches it.
    let spec_content_map = BTreeMap::new();
    let spec = ToolSpec {
        name: "yt-dlp".to_string(),
        runtime: mediapm_utils::Value::Resolved::Explicit(ToolRuntime {
            content_map: mediapm_utils::Value::Resolved::Explicit(spec_content_map.clone()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut doc = NickelDocument {
        tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([(
            "yt-dlp".to_string(),
            spec,
        )])),
        ..Default::default()
    };
    save_conductor_generated_document(&paths, &mut doc).expect("pre-save generated doc");

    let mut state = MediaPmState::default();
    state.managed_tools.push(ToolRegistryEntry {
        tool_id: "yt-dlp".to_string(),
        version: YT_DLP_SEEDED_TAG.to_string(),
        canonical_version: YT_DLP_SEEDED_COMMIT.to_string(),
        content_map_hash: content_map_hash(&spec_content_map),
        deployed_at: mediapm_utils::Timestamp::now(),
        resolved_tag: Some(YT_DLP_SEEDED_TAG.to_string()),
        resolved_version: Some(YT_DLP_SEEDED_TAG.to_string()),
        resolved_vcs_hash: Some(YT_DLP_SEEDED_COMMIT.to_string()),
    });

    let workspace_cas = super::open_workspace_cas_store(&paths).await.expect("open workspace cas");
    let desired_tools = BTreeMap::from([(
        "yt-dlp".to_string(),
        serde_json::to_value(ToolRequirement {
            version_spec: mediapm_utils::Value::Raw::Stated(ConfigVersionSpec::Exact(
                VersionSpecFields {
                    version: None,
                    vcs_hash: Some(YT_DLP_SEEDED_COMMIT.to_string()),
                    tag: None,
                },
            )),
            recheck_seconds: mediapm_utils::Value::Raw::Stated(recheck_seconds),
            ..Default::default()
        })
        .unwrap(),
    )]);
    let tracker = RecordingProgressTracker::new();

    let mut runtime = runtime_with(
        TEST_SECRET_POLICY,
        PlatformInheritedEnvVars::default(),
        PayloadStaging::InPlace,
        crate::config::RuntimeStepOutputConfig::default(),
    );
    runtime.user_config_dir_override = Some(cache_root_tmp.path().join("user-config"));
    let result = reconcile_desired_tools_until(
        workspace_cas,
        &paths,
        &runtime,
        &desired_tools,
        override_recheck,
        &state,
        Some(cache_root_tmp.path()),
        &tracker,
        None,
        None,
        CacheTtls::default(),
    )
    .await;

    unsafe {
        std::env::remove_var(crate::tools::provider::GITHUB_API_BASE_ENV);
    }

    let report = result.expect("reconcile must succeed").report;
    // Same resolve evidence as `tests_skip_path::SkipPathFixture::resolve_count`:
    // a backfill (resolved, then skipped) or a deployment the pass recorded. A
    // reuse-permitting policy returns the record's skip with neither.
    let resolved = report.resolved_field_backfills.iter().any(|entry| entry.tool_id == "yt-dlp")
        || report.tool_records.iter().any(|entry| entry.tool_id == "yt-dlp")
            && (report.tools_added > 0 || report.tools_updated > 0);
    assert!(resolved, "recheck = always must resolve the tool, not reuse it unseen: {report:?}");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "recheck = always must resolve, but a fresh metadata entry answers without HTTP"
    );
}

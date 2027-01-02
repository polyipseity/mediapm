//! Tool payload provisioning — thin wrapper around conductor's 3-phase pipeline.
//!
//! Delegates to the mediapm [`provider`](crate::tools::provider) module for
//! phase 1 (resolve), then to the conductor's [`fetch_tool_sources`]
//! for phase 2 (fetch) and [`process_tool_sources_with_recorded_version`]
//! for phase 3 (extract → CAS import → content map). This module adapts
//! the mediapm progress-bar API to the provider's callback-based progress
//! reporting and converts error and result types.

use std::collections::BTreeMap;
use std::sync::Arc;

use mediapm_cas::CasApi;
use mediapm_conductor::TaskPool;
use mediapm_conductor::cache_user_level::TOOL_CONTENT_DOMAIN;
use mediapm_conductor::tools::provider::{
    PayloadStageResolver, ResolvedSource, ResolvedToolFetch, SourceProducer,
    fetch_tool_sources_with_resolver, process_tool_sources_with_recorded_version,
};
use mediapm_utils::progress::{
    PrefixComponents, ProviderPhase, ProviderProgressCallback, ProviderProgressState, StatusCount,
    SuffixComponents,
};
use tokio::sync::Semaphore;

use crate::conductor_bridge::sync::{ProvisionFailure, ProvisionPhase};
use crate::error::MediaPmError;
use crate::output::{ProgressBarApi, ProgressScreenApi};
use crate::tools::downloader::ToolDownloadCache;
use crate::tools::provider::ResolvedToolMetadata;

/// Result of fetching and importing a tool payload into CAS.
#[derive(Debug, Clone)]
pub(super) struct FetchedToolPayload {
    /// Content map: sandbox-relative path → CAS hash hex string.
    pub(super) content_map: BTreeMap<String, String>,
    /// Per-OS executable path map (OS label → relative executable path
    /// without OS prefix). Passed to the preset layer to build the command
    /// selector template.
    pub(super) os_exec_paths: BTreeMap<String, String>,
    /// Human-readable version string (informational only — has zero semantic
    /// use in state logic). Provider-defined format; no prefix stripping or
    /// normalization is performed.
    pub(super) human_readable_version: String,
    /// Canonical version used for skip-if-up-to-date logic. Always set;
    /// the type is `String`, not `Option<String>`.
    pub(super) canonical_version: String,
    /// Resolved upstream git tag, or `None` when the provider has no tag.
    /// Mirrors the provider's why-empty rationale.
    pub(super) resolved_tag: Option<String>,
    /// Resolved upstream version string, or `None` when the provider has no
    /// version.
    pub(super) resolved_version: Option<String>,
    /// Resolved upstream VCS commit hash, or `None` when the provider has no
    /// hash.
    pub(super) resolved_vcs_hash: Option<String>,
    /// Per-candidate fetch failures a later chain member covered, in fetch
    /// order. Threaded to the sync report's warnings so a silently-covered
    /// fallback reaches the operator instead of only the log.
    pub(super) warnings: Vec<String>,
}

/// Outcome of the pre-resolve step that determines whether a tool should be
/// provisioned or skipped.
#[derive(Debug, Clone)]
pub(super) enum PreResolveOutcome {
    /// Tool should be fetched and imported normally.
    Resolved(ResolvedToolFetch, ResolvedToolMetadata),
    /// Tool is already provisioned at the given canonical version (skip).
    // WHY: production code destructures this variant in
    // `fetch_and_import_tool_payload` to render the skipped-tool resolve bar,
    // but nothing in the production call graph constructs it — the reconcile
    // loop's version-matched skip returns `EntryOutcome::Skipped` before it
    // reaches here. Only the unit tests below build a `Skip`, so `dead_code`
    // reports the variant as never constructed even though its match arms are
    // live. Deleting it would mean deleting those arms, i.e. removing the
    // documented skip-bar rendering path.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "matched by production skip-bar rendering but constructed only in tests; the production skip path returns EntryOutcome::Skipped earlier"
        )
    )]
    Skip {
        /// Human-readable version string (informational only).
        human_readable_version: String,
        /// Whether the version/tag lookups were served from metadata cache.
        metadata_cached: bool,
        /// Number of individual metadata lookups performed (e.g., ffmpeg = 6: the
        /// `FFmpeg-Builds` autobuild tag, that tag's asset list, the martin-riedl
        /// macOS-leg probe, and three jellyfin fallback reads — the repo index plus
        /// one pointer file per macOS arch — while every other tool performs 1).
        metadata_fetch_count: u32,
    },
}

/// Returns `true` if the source producer represents an archive download.
///
/// Archive sources produce compressed payloads that require decompression
/// (e.g., `.zip`, `.tar.gz`, `.tar.xz`). Binary sources are used as-is.
///
/// This classifies by the declared URL because it runs before the fetch, when
/// the bytes do not exist yet; the conductor decides extraction from the served
/// bytes and only falls back to the URL. The two agree on every chain in this
/// repository, whose declared head and served payload are both archives or both
/// binaries, and a chain that mixes them would show a wrong item total here
/// rather than a wrong extraction there.
fn is_archive_source(producer: &SourceProducer) -> bool {
    let url = match producer {
        SourceProducer::Fetch { urls } => urls.first(),
        SourceProducer::Chain { candidates } => candidates.iter().find_map(|c| match c {
            mediapm_conductor::tools::provider::PayloadCandidate::Fetch { urls } => urls.first(),
            _ => None,
        }),
        SourceProducer::NoPayload => None,
    };
    url.is_some_and(|url| infer_archive_format(url).is_some())
}

/// Infers archive format from a URL's file extension.
///
/// Returns `Some(format)` for recognized archive extensions, or `None` for
/// binary payloads.
///
/// The conductor's own resolver reads the served bytes first and consults the
/// URL only when they match no container header, so this extension table is
/// the pre-fetch half of that decision and not a copy of it.
fn infer_archive_format(url: &str) -> Option<&'static str> {
    let url_path = url.split('?').next().unwrap_or(url);
    let filename = url_path.trim_end_matches('/').split('/').next_back().unwrap_or(url_path);
    if filename.ends_with(".tar.xz") {
        Some("tar.xz")
    } else if filename.ends_with(".tar.gz")
        || std::path::Path::new(filename)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("tgz"))
    {
        Some("tar.gz")
    } else if std::path::Path::new(filename)
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("zip"))
        || filename == "zip"
    {
        Some("zip")
    } else {
        None
    }
}

/// Display form of a tool version: the `SemVer` version with its build
/// metadata (`+...`) stripped, e.g. `0.0.0+cfa32c3182b` -> `0.0.0`.
///
/// Progress labels use this and nothing else does: provider metadata,
/// `state.json`, and `canonical_version` keep the full string.
#[must_use]
pub(crate) fn display_version(version: &str) -> &str {
    version.split_once('+').map_or(version, |(base, _meta)| base)
}

/// Fills the pre-resolve `[res]` row with the version and lookup count the
/// resolve produced.
///
/// The row is created before the lookup (see `provision_entry`) so a
/// fetch-provider entry shows a child bar from job start instead of only once
/// its resolve returns; this is the post-resolve half. The version is the
/// provider's human-readable one with build metadata stripped, and the total is
/// the number of metadata lookups, so the row reads `{tool} {version} [res]
/// n/n`.
pub(super) fn fill_resolve_bar(
    bar: &dyn ProgressBarApi,
    tool_id: &str,
    human_readable_version: &str,
    metadata_fetch_count: u32,
) {
    bar.set_prefix_components(PrefixComponents {
        tool_name: tool_id.to_string(),
        version: display_version(human_readable_version).to_string(),
        phase: "res".to_string(),
        ..Default::default()
    });
    bar.set_total(metadata_fetch_count.into());
}

/// Parks a `[res]` row whose tool skipped without fetching.
///
/// The row carried the lookup count as its total, so it finishes at that
/// position and keeps a suffix that says why nothing was fetched: `skipped`,
/// with the cached lookup count when the metadata came from the cache. Both
/// the pre-resolve skip outcome and the composite skip after resolve finish
/// their row here, so the two paths cannot word the same state differently.
pub(super) fn finish_skipped_resolve_bar(
    bar: &dyn ProgressBarApi,
    metadata_cached: bool,
    metadata_fetch_count: u32,
) {
    bar.set_position(metadata_fetch_count.into());
    let statuses: &[StatusCount] = if metadata_cached {
        &[
            StatusCount { word: "skipped", count: None },
            StatusCount { word: "cached", count: Some(metadata_fetch_count) },
        ]
    } else {
        &[StatusCount { word: "skipped", count: None }]
    };
    bar.set_suffix_components(SuffixComponents {
        custom: SuffixComponents::status_list(statuses).custom,
        ..Default::default()
    });
    bar.finish_success();
}

/// Fetches a tool payload for **all** platforms, extracts each to a
/// per-OS temp directory, imports files to CAS under `{os}/` key prefixes,
/// and builds an OS-conditional command-selector template.
///
/// `group` provides 3 phase-agnostic progress bars per tool (res, fch,
/// pro). `resolve_bar` arrives already created and labelled by the caller,
/// which registers it before the lookup so the entry shows a child row from
/// job start; this function finishes it. Routes
/// [`mediapm_utils::progress::ProviderProgressSnapshot`] callbacks to the
/// matching bar by `snap.phase`. Item counters are displayed via
/// `set_prefix_components`; byte counters drive bar position
/// (`set_position`/`set_total`). The bridge does not interpret the meaning
/// of items or bytes — it only relays the values to the bar.
///
/// A bar reads as `{tool_id}{version_suffix} [{phase_abbr}]`, with
/// `version_suffix` empty when the tool reports no version (so the row is
/// `media-tagger [fch]`). The three fields reach the renderer as
/// [`PrefixComponents`], so a tool id carrying a space stays one field.
///
/// After phase 1 (resolve), a ranged-`GET` prefetch step fills
/// [`ResolvedSource::expected_size`] for each `Fetch`-producer source so
/// phase 2 progress bars can start with a byte total. The probe is
/// best-effort: a host that refuses leaves the size unknown and the bar grows
/// as bytes arrive.
///
/// The resolve bar shows `metadata_fetch_count` items (one per metadata lookup:
/// ffmpeg has 6 — the `FFmpeg-Builds` autobuild tag, that tag's asset list, the
/// martin-riedl build probe, and three jellyfin fallback reads, the repo index
/// plus one pointer file per macOS arch — while every other tool has 1). When
/// all metadata lookups were cache
/// hits, the bar shows `"N cached"` where N = `metadata_fetch_count` (e.g.
/// `6 cached`). When the tool is already up-to-date (Skip), the bar shows
/// `"skipped N cached"` (with the count when cached, e.g. `skipped 6 cached`)
/// or `"skipped"` otherwise. The fetch bar carries the source tally in its
/// prefix and bytes in its total: the providers' soft size bounds, which the
/// bar only ever raises as served sizes arrive.  Process bar shows the sum
/// of per-source items: archive sources contribute 2 items (decompress +
/// compress), binary sources contribute 1 item.  The fetch and process bars
/// are created on-demand, the fetch row before the size probe and the process
/// row before processing, so bars only appear when their phase actively runs.
///
/// `metadata_cache` is passed to the resolve phase for caching version/tag
/// resolution results. The consumer must NOT call `touch()` on the metadata
/// cache — its TTL is creation-time-based.
///
/// Returns `Ok(None)` when the tool has no provider sources.
///
/// Returns [`ProvisionFailure`] tagging the failing phase (`Fetch` or
/// `Process`) so the caller can abort the sync naming the exact stage.
#[expect(
    clippy::too_many_lines,
    reason = "provisioning pipeline orchestrates resolve/fetch/process phases; keeping it in one function preserves the phase ordering invariant"
)]
pub(super) async fn fetch_and_import_tool_payload(
    cas: &impl CasApi,
    tool_id: &str,
    cache: &ToolDownloadCache,
    group: &dyn ProgressScreenApi,
    resolve_bar: Arc<dyn ProgressBarApi>,
    outcome: PreResolveOutcome,
    resolver: Option<&dyn PayloadStageResolver>,
) -> Result<Option<FetchedToolPayload>, ProvisionFailure> {
    // Track created bars so we can mark them red on error.
    let mut error_bars: Vec<Arc<dyn crate::output::ProgressBarApi>> = Vec::new();

    // Helper to mark the still-active bars as failed before returning the
    // phase-tagged error. A fetch/process failure now aborts the whole sync
    // (fail fast), so the bars are finished red (`finish_error`, `[F]`) to
    // match the fatal outcome rather than the old non-fatal warning. Bars
    // already finished (e.g. resolve/fetch that succeeded before the failing
    // phase) are skipped so they keep their success status instead of being
    // retroactively marked failed.
    let finish_error_bars = |bars: &[Arc<dyn crate::output::ProgressBarApi>]| {
        for bar in bars {
            if !bar.is_finished() {
                bar.finish_error();
            }
        }
    };

    // Phase 1: Resolve — get source descriptors from the mediapm provider.
    let version_for_label = match &outcome {
        PreResolveOutcome::Resolved(_, metadata) => metadata.human_readable_version.as_str(),
        PreResolveOutcome::Skip { human_readable_version, .. } => human_readable_version.as_str(),
    };
    let version_for_label = display_version(version_for_label);
    let version_suffix =
        if version_for_label.is_empty() { String::new() } else { format!(" {version_for_label}") };
    // The fields each phase bar draws, given to the bar rather than rendered
    // into a label and read back out. Phase abbreviations: `[res]`, `[fch]`,
    // `[pro]`, `[cas]`.
    let bar_prefix = |phase: &str| PrefixComponents {
        tool_name: tool_id.to_string(),
        version: version_suffix.trim().to_string(),
        phase: phase.to_string(),
        ..Default::default()
    };
    let metadata_fetch_count = match &outcome {
        PreResolveOutcome::Resolved(_, metadata) => metadata.metadata_fetch_count,
        PreResolveOutcome::Skip { metadata_fetch_count, .. } => *metadata_fetch_count,
    };
    let bar_total = metadata_fetch_count;
    // The `[res]` row was created before the resolve lookup (see
    // `provision_entry`) and already carries the resolved version and lookup
    // count; this pass renders its outcome. Phase bars animate while they
    // carry live work (Task 6); their `finish_*` transitions park the row.
    error_bars.push(resolve_bar.clone());
    let (
        mut fetch,
        human_readable_version,
        canonical_version,
        resolved_tag,
        resolved_version,
        resolved_vcs_hash,
        metadata_warnings,
    ) = match outcome {
        PreResolveOutcome::Resolved(f, metadata) => {
            if metadata.metadata_cached {
                resolve_bar.set_suffix_components(SuffixComponents {
                    custom: SuffixComponents::status_list(&[StatusCount {
                        word: "cached",
                        count: Some(metadata.metadata_fetch_count),
                    }])
                    .custom,
                    ..Default::default()
                });
            }
            resolve_bar.set_position(bar_total.into());
            resolve_bar.finish_success();
            (
                f,
                metadata.human_readable_version,
                metadata.canonical_version,
                metadata.resolved_tag,
                metadata.resolved_version,
                metadata.resolved_vcs_hash,
                metadata.warnings,
            )
        }
        PreResolveOutcome::Skip { metadata_cached, metadata_fetch_count, .. } => {
            // Tool is already provisioned at this version — show resolve bar
            // with "skipped" indicator, then return early.
            finish_skipped_resolve_bar(resolve_bar.as_ref(), metadata_cached, metadata_fetch_count);
            return Ok(None);
        }
    };

    if fetch.sources.is_empty() {
        // No sources to fetch — return None without error bars since
        // no bars beyond resolve were created. Tools that perform metadata
        // lookups always have sources, so a metadata warning cannot be lost
        // here; one that did would be unreachable.
        return Ok(None);
    }

    // Compute total process items: archive sources get 2 (decompress + compress),
    // binary sources get 1.
    let total_process_items: u64 = fetch
        .sources
        .iter()
        .map(|s| if is_archive_source(&s.producer) { 2u64 } else { 1u64 })
        .sum();

    // Phase 2: Fetch — download (or generate) bytes for each source. The row is
    // created before the prefetch probe so it is visible during that gap too;
    // its byte denominator starts from the providers' soft size bounds (0 when
    // none is declared), passed at construction so the row never opens with one
    // total and is immediately reduced to another.
    let fetch_size_hint: u64 = fetch.sources.iter().filter_map(|s| s.size_hint_bytes).sum();
    let fetch_bar = group.add_bar_with_prefix(fetch_size_hint, &bar_prefix("fch"));
    fetch_bar.set_animating(true);
    error_bars.push(fetch_bar.clone());
    let fetch_bar_cb = fetch_bar.clone();
    let fetch_tool_id = tool_id.to_string();
    let fetch_version_suffix = version_suffix.clone();
    // Highest position drawn so far. The provider's soft size hint is only an
    // opening estimate seeded on `AddBar`; every callback replaces the total
    // with the measured `snap.bytes.1` so a served size smaller than the hint
    // is reported as measured/measured rather than measured/hint. The fill is
    // kept monotonic within the current displayed total, then clamped to that
    // total; clamping the total upward would mask a short final total.
    let fetch_last_pos = std::sync::Mutex::new(0u64);
    let fetch_progress: Option<ProviderProgressCallback> = Some(Arc::new(move |snap| {
        // Finalizing is one-way on the bar: once the provider's measured work is
        // over, later relayed updates (final counts, cache-store tails) keep the
        // row cyan instead of clearing it back to active.
        if snap.state == ProviderProgressState::Finalizing {
            fetch_bar_cb.begin_finalizing();
        }
        fetch_bar_cb.set_prefix_components(PrefixComponents {
            marker: String::new(),
            tool_name: fetch_tool_id.clone(),
            version: fetch_version_suffix.trim().to_string(),
            phase: "fch".to_string(),
            count: snap.items.0.to_string(),
            total: snap.items.1.to_string(),
        });
        let total = snap.bytes.1;
        let position = {
            let mut last_pos =
                fetch_last_pos.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            *last_pos = (*last_pos).max(snap.bytes.0).min(total);
            *last_pos
        };
        fetch_bar_cb.set_total(total);
        fetch_bar_cb.set_position(position);
    }));
    // Phase 1b+2: Overlap expected-size probes with source fetch. The fetch row
    // stays visible across the probe. Both futures start before either is
    // awaited (`tokio::join!`) so the ranged-GET probes do not add their full
    // latency to the download. The prefetch is best-effort (failures are
    // degraded, never propagated); the fetch result carries the phase error.
    // All prefetched work is awaited and recorded before derived work below.
    let source_pool = TaskPool::for_source_fetch();
    let (prefetch_results, downloaded_result) = tokio::join!(
        probe_expected_sizes(&fetch.sources, prefetch_cap()),
        fetch_tool_sources_with_resolver(
            &fetch,
            cache,
            TOOL_CONTENT_DOMAIN,
            fetch_progress,
            &source_pool,
            resolver,
        )
    );
    // Barrier: record prefetch results before derived work (process phase).
    apply_expected_sizes(&mut fetch.sources, prefetch_results.clone());
    let mut downloaded = match downloaded_result {
        Ok(d) => d,
        Err(e) => {
            finish_error_bars(&error_bars);
            return Err(ProvisionFailure {
                phase: ProvisionPhase::Fetch,
                source: MediaPmError::Workflow(format!("fetch failed: {e}")),
            });
        }
    };
    for (idx, total) in prefetch_results {
        if let Some(entry) = downloaded.entries.get_mut(idx) {
            let actual = entry.bytes.len() as u64;
            entry.expected_size = Some(total.max(actual));
        }
    }
    // Set fetch bar RHS message if some sources were cache-served.
    if downloaded.cached_count > 0 {
        let cached_count = u32::try_from(downloaded.cached_count).unwrap_or(u32::MAX);
        fetch_bar.set_suffix_components(SuffixComponents {
            custom: SuffixComponents::status_list(&[StatusCount {
                word: "cached",
                count: Some(cached_count),
            }])
            .custom,
            ..Default::default()
        });
    }
    fetch_bar.finish_success();

    // Phase 3: Process — extract archives, repack to uncompressed ZIP,
    // import to CAS, build content map + command selector.
    // The bar total is set to total_process_items (item count). This is
    // intentional — the byte-level total isn't known until the budget is
    // populated with source byte sizes. The budget starts with item count
    // as the aggregate total and refines to actual payload sizes as each
    // source begins processing.
    let process_bar = group.add_bar_with_prefix(total_process_items, &bar_prefix("pro"));
    process_bar.set_animating(true);
    error_bars.push(process_bar.clone());
    // The CAS-import row is independent work, not the process phase's tail:
    // the payload is packed when `[pro]` turns green, but the bytes are still
    // being written into the content-addressed store. It opens empty and is
    // driven by the CAS snapshots, so it never claims bytes the store has not
    // taken.
    let cas_bar = group.add_bar_with_prefix(0, &bar_prefix("cas"));
    cas_bar.set_animating(true);
    error_bars.push(cas_bar.clone());
    let process_bar_cb = process_bar.clone();
    let cas_bar_cb = cas_bar.clone();
    let pp_tool_id = tool_id.to_string();
    let pp_version_suffix = version_suffix.clone();
    // Each phase's row ends with its own work. The provider's Finalizing state
    // means no measured progress can arrive anymore, so the row is finished
    // green there instead of being held cyan (`begin_finalizing`) while the
    // other phase, the payload README, or the result merge still run: `[pro]`
    // turns green when packing/hashing ends even though `[cas]` keeps
    // streaming, and `[cas]` turns green when the last import lands.
    let pp_progress: Option<ProviderProgressCallback> = Some(Arc::new(move |snap| {
        if snap.phase == ProviderPhase::Cas {
            cas_bar_cb.set_prefix_components(PrefixComponents {
                marker: String::new(),
                tool_name: pp_tool_id.clone(),
                version: pp_version_suffix.trim().to_string(),
                phase: "cas".to_string(),
                count: snap.items.0.to_string(),
                total: snap.items.1.to_string(),
            });
            cas_bar_cb.set_position(snap.bytes.0);
            cas_bar_cb.set_total(snap.bytes.1);
            if snap.state == ProviderProgressState::Finalizing {
                cas_bar_cb.finish_success();
            }
        } else {
            process_bar_cb.set_prefix_components(PrefixComponents {
                marker: String::new(),
                tool_name: pp_tool_id.clone(),
                version: pp_version_suffix.trim().to_string(),
                phase: "pro".to_string(),
                count: snap.items.0.to_string(),
                total: snap.items.1.to_string(),
            });
            process_bar_cb.set_position(snap.bytes.0);
            process_bar_cb.set_total(snap.bytes.1);
            if snap.state == ProviderProgressState::Finalizing {
                process_bar_cb.finish_success();
            }
        }
    }));
    // Fetch feedback: a multi-candidate chain can serve a different member
    // than the resolve phase predicted (HTTP failure or `.sha256` mismatch
    // fails a member over), so the canonical version is re-derived from the
    // URLs that actually served before the payload is recorded. It is computed
    // here, ahead of processing, because the payload README prints it: the
    // README and `state.json` must name the same version, and the recorded one
    // is the post-fetch value.
    let canonical_version = crate::tools::provider::canonical_version_after_fetch(
        tool_id,
        &canonical_version,
        &downloaded.entries,
    );
    let readme_version = (!canonical_version.is_empty()).then_some(canonical_version.as_str());
    let result = match process_tool_sources_with_recorded_version(
        &downloaded,
        cas,
        pp_progress,
        readme_version,
        &source_pool,
    )
    .await
    {
        Ok(r) => r,
        Err(e) => {
            finish_error_bars(&error_bars);
            return Err(ProvisionFailure {
                phase: ProvisionPhase::Process,
                source: MediaPmError::Workflow(format!("process failed: {e}")),
            });
        }
    };
    process_bar.finish_success();
    cas_bar.finish_success();

    // Both phases report non-fatal problems through the same channel: the
    // fetch's covered candidates, the process phase's skipped archive entries,
    // and the resolve's stale-metadata notice. The sync summary treats a
    // non-empty list as a warning.
    let mut warnings = metadata_warnings;
    warnings.extend(downloaded.warnings);
    warnings.extend(result.warnings);

    Ok(Some(FetchedToolPayload {
        content_map: result.content_map,
        os_exec_paths: result.os_exec_paths,
        human_readable_version,
        canonical_version,
        resolved_tag,
        resolved_version,
        resolved_vcs_hash,
        warnings,
    }))
}

/// # HTTP client policy
///
/// Uses the process-wide shared client from
/// [`shared_http_client`](mediapm_conductor::http::client::shared_http_client).
/// Connection pooling, TLS reuse, and DNS caching are managed centrally.
/// Do NOT create a [`reqwest::Client`] locally — always use the shared instance.
///
/// Sends a one-byte ranged `GET` (`Range: bytes=0-0`) to populate
/// `expected_size` on each `Fetch`-producer source. The request carries the
/// method the fetch itself uses, because a `HEAD` probe is not answered
/// everywhere: martin-riedl replies 404 to `HEAD` while serving `GET`, which
/// left its sources with no byte total. The payload total comes from
/// `Content-Range` (`bytes 0-0/<total>`) when the server honours the range and
/// answers `206`, and from `Content-Length` when it ignores the range and
/// returns the whole payload as `200`.
///
/// Failures are silently ignored — `expected_size` stays as it was and the
/// existing Content-Length fallback in phase 2 applies. A transport error, a
/// non-success status, an unparsable `Content-Range`, or a zero size all
/// record nothing.
///
/// Returns the prefetch probe concurrency cap: configured source-fetch
/// concurrency, default 4, never above the HTTP per-host gate default (4).
fn prefetch_cap() -> usize {
    mediapm_conductor::task_pool::source_fetch_io_cap().unwrap_or(4).min(4)
}

/// Probes run concurrently, bounded by the configured source-fetch concurrency
/// and never above the HTTP per-host gate default (4).
#[cfg(test)]
async fn prefetch_expected_sizes(sources: &mut [ResolvedSource]) {
    prefetch_expected_sizes_with_cap(sources, prefetch_cap()).await;
}

/// Probes run concurrently with an explicit cap.
#[cfg(test)]
async fn prefetch_expected_sizes_with_cap(sources: &mut [ResolvedSource], cap: usize) {
    let results = probe_expected_sizes(sources, cap).await;
    apply_expected_sizes(sources, results);
}

/// Applies probed sizes to sources. Runs after the probe barrier so derived
/// work (process/finalization) sees every recorded size.
fn apply_expected_sizes(sources: &mut [ResolvedSource], results: Vec<(usize, u64)>) {
    for (idx, content_length) in results {
        sources[idx].expected_size = Some(content_length);
    }
}

/// Probes each source's expected byte size without mutating the source list.
///
/// Returns `(source_index, total_bytes)` pairs for probes that produced a
/// usable total. Failures are silently ignored, preserving the existing
/// degradation policy: the source keeps its previous/hint size.
async fn probe_expected_sizes(sources: &[ResolvedSource], cap: usize) -> Vec<(usize, u64)> {
    let Ok(client) = mediapm_conductor::http::client::shared_http_client() else {
        return Vec::new();
    };
    let probe_timeout = std::time::Duration::from_secs(10);
    let cap = cap.max(1);
    let semaphore = Arc::new(Semaphore::new(cap));

    let tasks: Vec<_> = sources
        .iter()
        .enumerate()
        .filter_map(|(idx, source)| {
            let url = match &source.producer {
                SourceProducer::Fetch { urls } => urls.first()?.clone(),
                SourceProducer::Chain { candidates } => {
                    candidates.iter().find_map(|c| match c {
                        mediapm_conductor::tools::provider::PayloadCandidate::Fetch { urls } => {
                            urls.first().cloned()
                        }
                        _ => None,
                    })?
                }
                SourceProducer::NoPayload => return None,
            };
            let client = client.clone();
            let semaphore = semaphore.clone();
            Some(async move {
                let _permit = semaphore.acquire().await.expect("semaphore closed");
                // Ask with the method the fetch uses. martin-riedl answers
                // `HEAD` with 404 and serves only `GET`, so a `HEAD` probe
                // recorded nothing for its sources. `Range: bytes=0-0` keeps
                // the probe to one byte; the size comes from `Content-Range`
                // when the server honours the range and from `Content-Length`
                // when it answers with the whole payload instead.
                let request = client
                    .get(&url)
                    .header(reqwest::header::RANGE, "bytes=0-0")
                    .timeout(probe_timeout);
                let request = mediapm_conductor::http::client::send_gated(&client, request).await;
                if let Ok(response) = request
                    && response.status().is_success()
                {
                    if let Some(total) = response
                        .headers()
                        .get(reqwest::header::CONTENT_RANGE)
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.rsplit('/').next())
                        .and_then(|total| total.trim().parse::<u64>().ok())
                        && total > 0
                    {
                        return Some((idx, total));
                    }
                    if let Some(content_length) = response.content_length()
                        && content_length > 0
                    {
                        return Some((idx, content_length));
                    }
                }
                None
            })
        })
        .collect();

    let results: Vec<Option<(usize, u64)>> = futures_util::future::join_all(tasks).await;
    results.into_iter().flatten().collect()
}

/// Tests for the provisioning pipeline: phase ordering, progress reporting,
/// payload identity, and the macOS base-URL seams.
///
/// A test that sets a seam variable runs in a debug build — the build that
/// reads the variable — and takes the process env lock while it reads. Every
/// workspace gate builds in debug.
#[cfg(test)]
mod tests {
    use mediapm_cas::storage::in_memory::{InMemoryCas, new_in_memory_cas};
    use mediapm_conductor::cache::Cache;
    use mediapm_conductor::cache_user_level::{CacheTtls, TOOL_METADATA_DOMAIN, UserLevelCache};
    use mediapm_conductor::tools::provider::{ArchiveLayout, VersionSpec, host_arch_label};
    use mediapm_utils::progress::ProgressTerminal;
    use mediapm_utils::progress::recording::{ProgressOp, RecordingProgressTracker};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use crate::example_isolation::lock_process_env;

    use super::*;

    /// Builds a `ResolvedToolMetadata` for tests where resolved fields are
    /// intentionally absent (matches the default `None` state).
    fn test_metadata(
        human_readable_version: &str,
        canonical_version: &str,
        metadata_cached: bool,
        metadata_fetch_count: u32,
    ) -> ResolvedToolMetadata {
        ResolvedToolMetadata {
            human_readable_version: human_readable_version.to_string(),
            canonical_version: canonical_version.to_string(),
            metadata_cached,
            metadata_fetch_count,
            resolved_tag: None,
            resolved_version: None,
            resolved_vcs_hash: None,
            warnings: Vec::new(),
        }
    }

    /// The pre-resolve `[res]` row `provision_entry` creates and fills, built
    /// through the same [`ResolveRow`] the production path uses so a test
    /// cannot drift from the row's constructor, its fill, or its hand-off.
    fn resolve_row(
        group: &dyn ProgressScreenApi,
        tool_id: &str,
        outcome: &PreResolveOutcome,
    ) -> Arc<dyn ProgressBarApi> {
        let row = crate::conductor_bridge::sync::ResolveRow::new(group, tool_id, true);
        let (version, total) = match outcome {
            PreResolveOutcome::Resolved(_, metadata) => {
                (metadata.human_readable_version.as_str(), metadata.metadata_fetch_count)
            }
            PreResolveOutcome::Skip { human_readable_version, metadata_fetch_count, .. } => {
                (human_readable_version.as_str(), *metadata_fetch_count)
            }
        };
        row.fill(tool_id, version, total);
        row.take().expect("a fetch-provider entry owns a resolve row")
    }

    /// [`fetch_and_import_tool_payload`] with the pre-resolve row rebuilt from
    /// the outcome, so a test states the tool behaviour it checks rather than
    /// the row bookkeeping `provision_entry` does around it.
    async fn fetch_and_import_with_resolve_row(
        cas: &impl CasApi,
        tool_id: &str,
        cache: &ToolDownloadCache,
        group: &dyn ProgressScreenApi,
        outcome: PreResolveOutcome,
    ) -> Result<Option<FetchedToolPayload>, ProvisionFailure> {
        let resolve_row = resolve_row(group, tool_id, &outcome);
        fetch_and_import_tool_payload(cas, tool_id, cache, group, resolve_row, outcome, None).await
    }

    /// A hermetic mock-server-backed fetch for resolve-bar tests.
    ///
    /// The resolve-bar tests assert progress/label behavior, not real network
    /// fetching. `provider::media_tagger::sources(false)` now returns the real
    /// fallback chain (local/release URL/debug artifact), which is not hermetic.
    /// This helper serves a tiny payload per OS so the fetch+import succeeds.
    async fn mock_fetch_for_tool(tool_id: &str) -> (MockServer, ResolvedToolFetch) {
        let mock_server = MockServer::start().await;
        let binaries: &[(&str, &str, &[u8])] = &[
            ("windows", "fake-windows.bin", b"fake windows bytes"),
            ("macos", "fake-macos.bin", b"fake macos bytes"),
            ("linux", "fake-linux.bin", b"fake linux bytes"),
        ];
        for (_os_name, filename, bytes) in binaries {
            Mock::given(method("GET"))
                .and(path(format!("/{filename}")))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_bytes(bytes.to_vec())
                        .insert_header("Content-Length", bytes.len().to_string()),
                )
                .mount(&mock_server)
                .await;
        }
        let fetch = ResolvedToolFetch {
            tool_id: tool_id.to_string(),
            sources: binaries
                .iter()
                .map(|(os_name, filename, _)| ResolvedSource {
                    os: (*os_name).to_string(),
                    arch: host_arch_label(),
                    producer: SourceProducer::Fetch {
                        urls: vec![format!(
                            "http://127.0.0.1:{}/{filename}",
                            mock_server.address().port()
                        )],
                    },
                    expected_size: None,
                    size_hint_bytes: None,
                    identity: None,
                    layout: ArchiveLayout::none(),
                })
                .collect(),
        };
        (mock_server, fetch)
    }

    #[tokio::test]
    async fn fetch_and_import_rejects_unknown_tool() {
        let _env = lock_process_env();
        let _cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let _tracker = RecordingProgressTracker::new();
        // Resolution is now handled before fetch_and_import_tool_payload;
        // verify that resolve_tool_fetch rejects unknown tools.
        let resolve_result = crate::tools::provider::resolve_tool_fetch(
            "nonexistent-tool",
            &VersionSpec::Latest,
            Some((&*cache, TOOL_METADATA_DOMAIN)),
            None,
        )
        .await;
        assert!(resolve_result.is_err(), "resolve_tool_fetch should reject unknown tools");
        cache.shutdown().await;
    }

    /// A bar that already finished keeps its status when a later phase fails.
    ///
    /// The resolve bar is finished success before the fetch begins, and
    /// `finish_error_bars` walks every bar the pass created. Without its
    /// `is_finished()` guard, the fetch failure below would repaint the
    /// resolved row red — telling the operator that resolution failed when it
    /// had already succeeded.
    ///
    /// The assertion reads a real terminal's frame because it pins the row's
    /// rendered status, not only the recorded op.
    #[tokio::test]
    async fn a_fetch_failure_does_not_fail_the_finished_resolve_bar() {
        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache = Cache::open(tmp.path(), &[CacheTtls::default().content_domain()])
            .await
            .expect("cache open");
        let cache = UserLevelCache::from_cache(cache);

        let term = indicatif::InMemoryTerm::new(24, 100);
        let terminal = ProgressTerminal::builder()
            .with_term_like(Box::new(term.clone()))
            .with_pre_roll_capture(Box::new(indicatif::InMemoryTerm::new(24, 100)))
            .with_ticker_enabled(false)
            .capacity(4)
            .build();
        let screen = terminal.screen().build();

        // A port nothing listens on: the fetch leg fails at once, with no
        // server to start and nothing to reach over the network.
        let fetch = ResolvedToolFetch {
            tool_id: "yt-dlp".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: host_arch_label(),
                producer: SourceProducer::Fetch {
                    urls: vec!["http://127.0.0.1:9/yt-dlp_linux".to_string()],
                },
                expected_size: None,
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };
        let outcome =
            PreResolveOutcome::Resolved(fetch, test_metadata("2025.07.15", "abc", true, 1));

        let failure = fetch_and_import_with_resolve_row(&cas, "yt-dlp", &cache, &screen, outcome)
            .await
            .expect_err("an unreachable candidate must fail the pass");
        assert_eq!(failure.phase, ProvisionPhase::Fetch, "the failure names its phase");

        screen.tick();
        let contents = term.contents();
        let row = |phase: &str| {
            contents
                .lines()
                .find(|line| line.contains(phase))
                .unwrap_or_else(|| panic!("no {phase} row in:\n{contents}"))
                .to_string()
        };
        assert!(
            !row("[res]").contains("[F]"),
            "the resolved row succeeded before the fetch ran and must keep that status:\n{contents}"
        );
        assert!(
            row("[fch]").contains("[F]"),
            "the fetch row is the one that failed, so it carries the red marker:\n{contents}"
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn fetch_and_import_ytdlp_full_pipeline() {
        let _env = lock_process_env();
        // Full 3-phase pipeline (resolve → fetch → process) for a tool
        // with URL-based Fetch sources. Uses wiremock to serve download
        // payloads and pre-seeds the metadata cache for tag resolution.

        // Start a wiremock server for controlled HTTP responses.
        let mock_server = MockServer::start().await;
        let binaries = vec![
            ("yt-dlp.exe", &b"fake yt-dlp windows binary"[..]),
            ("yt-dlp_macos", &b"fake yt-dlp macos binary"[..]),
            ("yt-dlp_linux", &b"fake yt-dlp linux binary"[..]),
        ];
        for (filename, bytes) in &binaries {
            Mock::given(method("GET"))
                .and(path(format!("/{filename}")))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_bytes(bytes.to_vec())
                        .insert_header("Content-Length", bytes.len().to_string()),
                )
                .mount(&mock_server)
                .await;
        }

        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();

        // Pre-seed the metadata cache with a stable tag+hash (no network).
        // Cache format is "{tag}\n{hash}" for resolve_latest_github_tag.
        let tag = "2025.07.15";
        let hash = "fdec00e0bf530dc6c3cc7b1dd780e95d9ae460e9";
        let api_key = "https://api.github.com/repos/yt-dlp/yt-dlp/releases/latest";
        cache.store_bytes(TOOL_METADATA_DOMAIN, api_key, format!("{tag}\n{hash}").as_bytes()).await;

        // Resolve normally — metadata cache returns the pre-seeded tag.
        let (mut fetch, metadata) = crate::tools::provider::resolve_tool_fetch(
            "yt-dlp",
            &VersionSpec::Latest,
            Some((&*cache, TOOL_METADATA_DOMAIN)),
            None,
        )
        .await
        .unwrap();

        // Patch download URLs to point at wiremock (so the prefetch probe and
        // download hit the local server instead of GitHub).
        for source in &mut fetch.sources {
            let SourceProducer::Fetch { urls } = &mut source.producer else {
                panic!("expected Fetch producer")
            };
            for url in urls.iter_mut() {
                let filename = url.rsplit('/').next().unwrap_or(url);
                *url = format!("http://127.0.0.1:{}/{}", mock_server.address().port(), filename);
            }
        }

        let outcome = PreResolveOutcome::Resolved(fetch, metadata);
        let result =
            fetch_and_import_with_resolve_row(&cas, "yt-dlp", &cache, &tracker, outcome).await;
        let os_labels = ["windows", "macos", "linux"];
        match result {
            Ok(Some(payload)) => {
                assert_eq!(
                    payload.content_map.len(),
                    4,
                    "expected 3 content-map entries for yt-dlp plus the payload README"
                );
                assert_eq!(payload.os_exec_paths.len(), 3, "expected 3 OS exec paths for yt-dlp");
                for os in &os_labels {
                    // The canonical-name policy uses the tool id and keeps only
                    // a Windows `.exe` suffix; the upstream asset names carry a
                    // platform suffix instead.
                    let expected = if *os == "windows" { "yt-dlp.exe" } else { "yt-dlp" };
                    let key = format!("{os}/{expected}");
                    assert!(
                        payload.content_map.contains_key(&key),
                        "missing {key} in content_map for yt-dlp"
                    );
                    assert_eq!(
                        payload.os_exec_paths.get(*os).map(String::as_str),
                        Some(expected),
                        "{os} exec path mismatch for yt-dlp"
                    );
                }
                assert!(
                    !payload.canonical_version.is_empty(),
                    "canonical_version should be populated"
                );
                assert_eq!(
                    payload.canonical_version, "fdec00e0bf530dc6c3cc7b1dd780e95d9ae460e9",
                    "canonical version should be the git commit hash",
                );
            }
            Ok(None) => panic!("yt-dlp should return Ok(Some(...)), got Ok(None)"),
            Err(e) => panic!("yt-dlp should succeed, got Err({e:?})"),
        }
        cache.shutdown().await;
    }

    /// The `[fch]` row reconciles its total to the measured byte count: the
    /// providers' hint is only an opening estimate and the measured total
    /// replaces it, even when the served size is smaller (or larger) than the
    /// hint. The fill stays clamped within the displayed total so a stale
    /// position never exceeds the current total.
    #[tokio::test]
    async fn fetch_bar_total_reconciles_to_measured_bytes() {
        // (hint, served body length). `body_len` is the measured byte count the
        // provider reports as both position and total in its final snapshot.
        let cases: &[(u64, usize)] = &[
            (15_000_000, 6_500_000), // regression: hint overestimates (rsgain-shaped)
            (4_096, 17),             // small measured body below a soft hint
            (100, 200),              // measured body larger than the hint
        ];
        for (hint, body_len) in cases {
            let mock_server = MockServer::start().await;
            let body = vec![b'x'; *body_len];
            Mock::given(method("GET"))
                .and(path("/tool.bin"))
                .respond_with(ResponseTemplate::new(200).set_body_bytes(body))
                .mount(&mock_server)
                .await;

            let cas = new_in_memory_cas();
            let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
            let cache =
                Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
            let cache = UserLevelCache::from_cache(cache);
            let tracker = RecordingProgressTracker::new();
            let fetch = ResolvedToolFetch {
                tool_id: "test-tool".to_string(),
                sources: vec![ResolvedSource {
                    os: "linux".to_string(),
                    arch: host_arch_label(),
                    producer: SourceProducer::Fetch {
                        urls: vec![format!("{}/tool.bin", mock_server.uri())],
                    },
                    expected_size: None,
                    size_hint_bytes: Some(*hint),
                    identity: None,
                    layout: ArchiveLayout::none(),
                }],
            };
            let outcome =
                PreResolveOutcome::Resolved(fetch, test_metadata("1.0.0", "abc", true, 1));

            fetch_and_import_with_resolve_row(&cas, "test-tool", &cache, &tracker, outcome)
                .await
                .unwrap_or_else(|e| {
                    panic!(
                        "the single served source provisions (hint={hint}, body_len={body_len}): {e:?}"
                    )
                });

            let recorded = tracker.recorded();
            let fetch_bar = recorded
                .iter()
                .find_map(|entry| match &entry.op {
                    ProgressOp::AddBar { label, .. } if label.contains("[fch]") => Some(entry.bar),
                    _ => None,
                })
                .expect("the fetch row was added");
            let (mut total, mut position, mut saw_finalizing) = (0u64, 0u64, false);
            for entry in recorded.iter().filter(|entry| entry.bar == fetch_bar) {
                match &entry.op {
                    ProgressOp::AddBar { total: added, .. } => total = *added,
                    ProgressOp::SetTotal { total: next } => {
                        total = *next;
                    }
                    ProgressOp::SetPosition { pos } => {
                        position = *pos;
                        assert!(
                            position <= total,
                            "fetch position exceeded displayed total (hint={hint}, body_len={body_len}): {position} > {total}"
                        );
                    }
                    ProgressOp::BeginFinalizing => saw_finalizing = true,
                    _ => {}
                }
            }
            let measured = *body_len as u64;
            assert_eq!(
                total, measured,
                "fetch total must reconcile to measured bytes (hint={hint}, body_len={body_len})"
            );
            assert_eq!(
                position, measured,
                "fetch position must end at measured bytes (hint={hint}, body_len={body_len})"
            );
            assert!(saw_finalizing, "fetch bar must finalize (hint={hint}, body_len={body_len})");
            assert!(
                position >= total,
                "fetch row must not finish short (hint={hint}, body_len={body_len}): position={position} total={total}"
            );
            cache.shutdown().await;
        }
    }

    /// Restores the process-wide `console` colour switch on drop.
    ///
    /// `console` turns colour off when stdout is not a TTY, as under a test
    /// harness, so a test that asserts SGR bytes has to turn it on and put it
    /// back afterwards.
    struct RestoreColours(bool);

    impl Drop for RestoreColours {
        fn drop(&mut self) {
            console::set_colors_enabled(self.0);
        }
    }

    /// A CAS whose streamed payload import blocks until the test releases it,
    /// so the `[cas]` row can be read while its import is still running.
    struct BlockingCas {
        inner: InMemoryCas,
        entered: Semaphore,
        release: Semaphore,
    }

    impl BlockingCas {
        fn new() -> Self {
            Self {
                inner: new_in_memory_cas(),
                entered: Semaphore::new(0),
                release: Semaphore::new(0),
            }
        }
    }

    #[async_trait::async_trait]
    impl CasApi for BlockingCas {
        async fn put(
            &self,
            data: bytes::Bytes,
        ) -> Result<mediapm_cas::Hash, mediapm_cas::CasError> {
            self.inner.put(data).await
        }

        async fn put_stream<R: tokio::io::AsyncRead + Send + Unpin>(
            &self,
            mut reader: R,
        ) -> Result<mediapm_cas::Hash, mediapm_cas::CasError> {
            use tokio::io::AsyncReadExt;
            let mut buf = Vec::new();
            reader.read_to_end(&mut buf).await?;
            // Announce the import, then block: the `[cas]` row must read
            // active, not success, while this runs.
            self.entered.add_permits(1);
            self.release.acquire().await.expect("release semaphore").forget();
            self.inner.put(bytes::Bytes::from(buf)).await
        }

        async fn stat(
            &self,
            hash: mediapm_cas::Hash,
        ) -> Result<mediapm_cas::ObjectMeta, mediapm_cas::CasError> {
            self.inner.stat(hash).await
        }

        async fn delete(&self, hash: mediapm_cas::Hash) -> Result<(), mediapm_cas::CasError> {
            self.inner.delete(hash).await
        }

        async fn get_to_writer<W: tokio::io::AsyncWrite + Send + Unpin>(
            &self,
            hash: mediapm_cas::Hash,
            writer: W,
        ) -> Result<(), mediapm_cas::CasError> {
            self.inner.get_to_writer(hash, writer).await
        }
    }

    /// A CAS whose write paths always fail, so a provisioning pass ends in its
    /// error arm after the process phase has already completed.
    struct FailingCas {
        inner: InMemoryCas,
    }

    impl FailingCas {
        fn new() -> Self {
            Self { inner: new_in_memory_cas() }
        }
    }

    #[async_trait::async_trait]
    impl CasApi for FailingCas {
        async fn put(
            &self,
            _data: bytes::Bytes,
        ) -> Result<mediapm_cas::Hash, mediapm_cas::CasError> {
            Err(mediapm_cas::CasError::Internal("injected CAS put failure".to_string()))
        }

        async fn put_stream<R: tokio::io::AsyncRead + Send + Unpin>(
            &self,
            _reader: R,
        ) -> Result<mediapm_cas::Hash, mediapm_cas::CasError> {
            Err(mediapm_cas::CasError::Internal("injected CAS stream failure".to_string()))
        }

        async fn stat(
            &self,
            hash: mediapm_cas::Hash,
        ) -> Result<mediapm_cas::ObjectMeta, mediapm_cas::CasError> {
            self.inner.stat(hash).await
        }

        async fn delete(&self, hash: mediapm_cas::Hash) -> Result<(), mediapm_cas::CasError> {
            self.inner.delete(hash).await
        }

        async fn get_to_writer<W: tokio::io::AsyncWrite + Send + Unpin>(
            &self,
            hash: mediapm_cas::Hash,
            writer: W,
        ) -> Result<(), mediapm_cas::CasError> {
            self.inner.get_to_writer(hash, writer).await
        }
    }

    /// Waits until the blocking CAS import is entered, bounded so a regression
    /// that never reaches it fails instead of hanging the test.
    async fn wait_for_cas_import<F>(future: &mut F, cas: &BlockingCas, what: &str)
    where
        F: std::future::Future + Unpin,
        F::Output: std::fmt::Debug,
    {
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            tokio::select! {
                result = future => {
                    panic!("{what} finished before the CAS import was released: {result:?}")
                }
                _ = cas.entered.acquire() => {}
            }
        })
        .await
        .expect("the CAS import parks");
    }

    /// The `[pro]` row is green as soon as packing ends, while the CAS import
    /// is still blocked, and `[cas]` carries the import on its own row.
    #[tokio::test]
    async fn process_row_is_green_while_its_cas_import_blocks() {
        let _env = lock_process_env();
        let mock_server = MockServer::start().await;
        let zip = test_zip(&[("tool", b"fake executable bytes")]);
        Mock::given(method("GET"))
            .and(path("/tool.zip"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(zip.clone()))
            .mount(&mock_server)
            .await;

        let cas = BlockingCas::new();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);

        let term = indicatif::InMemoryTerm::new(24, 100);
        let terminal = ProgressTerminal::builder()
            .with_term_like(Box::new(term.clone()))
            .with_pre_roll_capture(Box::new(indicatif::InMemoryTerm::new(24, 100)))
            .with_ticker_enabled(false)
            .capacity(4)
            .build();
        let screen = terminal.screen().build();

        let fetch = ResolvedToolFetch {
            tool_id: "test-tool".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: host_arch_label(),
                producer: SourceProducer::Fetch {
                    urls: vec![format!("{}/tool.zip", mock_server.uri())],
                },
                expected_size: Some(zip.len() as u64),
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };
        let outcome = PreResolveOutcome::Resolved(fetch, test_metadata("1.0.0", "abc", true, 1));

        let mut provisioning = Box::pin(fetch_and_import_with_resolve_row(
            &cas,
            "test-tool",
            &cache,
            &screen,
            outcome,
        ));
        wait_for_cas_import(&mut provisioning, &cas, "provisioning").await;

        let row = |contents: &str, phase: &str| {
            contents
                .lines()
                .find(|line| line.contains(phase))
                .unwrap_or_else(|| panic!("no {phase} row in:\n{contents}"))
                .to_string()
        };
        // `console` turns colour off when stdout is not a TTY, as under a test
        // harness, so the coloured status marker is only rendered with the
        // process-wide switch on. The guard restores the previous value.
        let _colours = RestoreColours(console::colors_enabled());
        console::set_colors_enabled(true);
        screen.tick();
        // `contents` drops the SGR bytes, so the colour is only visible in the
        // formatted frame; the text itself is unchanged.
        let blocked_grid =
            String::from_utf8(term.contents_formatted()).expect("formatted grid is UTF-8");
        let blocked = row(&blocked_grid, "[pro]");
        assert!(
            blocked.contains("\x1b[32m█"),
            "the process row is green once its measured work ends: {blocked:?}"
        );
        assert!(!blocked.contains('…'), "a green row drops the finalizing marker: {blocked:?}");
        assert!(
            blocked.contains("2/2"),
            "both archive items are counted when packing ends: {blocked:?}"
        );
        let blocked_cas = row(&blocked_grid, "[cas]");
        assert!(
            blocked_cas.contains("[cas] 0/1"),
            "the CAS row counts its own item, still unlanded: {blocked_cas:?}"
        );
        assert!(
            blocked_cas.contains("\x1b[33m█") && !blocked_cas.contains("\x1b[32m█"),
            "the CAS row is active (yellow), not finished green, before its import lands: \
             {blocked_cas:?}"
        );

        cas.release.add_permits(1);
        provisioning.await.expect("provisioning succeeds once the import lands");

        // The process row was already green; the CAS row turns green when the
        // import lands.
        screen.tick();
        let finished_grid =
            String::from_utf8(term.contents_formatted()).expect("formatted grid is UTF-8");
        let finished = row(&finished_grid, "[pro]");
        assert!(
            finished.contains("\x1b[32m█") && finished.contains("2/2"),
            "the process row stays green at its total: {finished:?}"
        );
        let finished_cas = row(&finished_grid, "[cas]");
        assert!(
            finished_cas.contains("\x1b[32m█"),
            "the CAS row is green once the import lands: {finished_cas:?}"
        );
        cache.shutdown().await;
    }

    /// A failed CAS import finishes `[cas]` red while `[pro]` keeps its green.
    ///
    /// Packing succeeded before the import ran, so the process row's success is
    /// the intended state; the import's own row and the caller's overall row
    /// carry the failure. The overall row is finished here the way the sync
    /// caller does in its provisioning-failure arm
    /// (`conductor_bridge/sync/mod.rs`, `pb.finish_error()`), because
    /// [`fetch_and_import_tool_payload`] owns only the per-tool rows.
    #[tokio::test]
    async fn a_cas_import_failure_finishes_the_cas_and_overall_rows_red() {
        let _env = lock_process_env();
        let mock_server = MockServer::start().await;
        let zip = test_zip(&[("tool", b"fake executable bytes")]);
        Mock::given(method("GET"))
            .and(path("/tool.zip"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(zip.clone()))
            .mount(&mock_server)
            .await;

        let cas = FailingCas::new();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);

        let term = indicatif::InMemoryTerm::new(24, 100);
        let terminal = ProgressTerminal::builder()
            .with_term_like(Box::new(term.clone()))
            .with_pre_roll_capture(Box::new(indicatif::InMemoryTerm::new(24, 100)))
            .with_ticker_enabled(false)
            .capacity(6)
            .build();
        let (screen, overall) = terminal.screen().with_overall("syncing tools", 1).build();

        let fetch = ResolvedToolFetch {
            tool_id: "test-tool".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: host_arch_label(),
                producer: SourceProducer::Fetch {
                    urls: vec![format!("{}/tool.zip", mock_server.uri())],
                },
                expected_size: Some(zip.len() as u64),
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };
        let outcome = PreResolveOutcome::Resolved(fetch, test_metadata("1.0.0", "abc", true, 1));

        let result =
            fetch_and_import_with_resolve_row(&cas, "test-tool", &cache, &screen, outcome).await;
        assert!(result.is_err(), "the injected CAS failure aborts provisioning: {result:?}");
        overall.finish_error();

        let _colours = RestoreColours(console::colors_enabled());
        console::set_colors_enabled(true);
        screen.tick();
        let grid = String::from_utf8(term.contents_formatted()).expect("formatted grid is UTF-8");
        let row = |contents: &str, phase: &str| {
            contents
                .lines()
                .find(|line| line.contains(phase))
                .unwrap_or_else(|| panic!("no {phase} row in:\n{contents}"))
                .to_string()
        };
        // Intended: packing completed, so the process row stays green at its
        // total even though the import that followed failed.
        let process = row(&grid, "[pro]");
        assert!(
            process.contains("\x1b[32m█") && process.contains("2/2"),
            "the process row keeps its success: {process:?}"
        );
        let cas_row = row(&grid, "[cas]");
        assert!(
            cas_row.contains("\x1b[31m[F]") && !cas_row.contains("\x1b[32m"),
            "a failed import finishes the CAS row red: {cas_row:?}"
        );
        let overall_row = row(&grid, "syncing tools");
        assert!(
            overall_row.contains("\x1b[31m"),
            "the caller's overall row is red on a provisioning failure: {overall_row:?}"
        );
        cache.shutdown().await;
    }

    /// Reads the payload README back out of the CAS through its content-map
    /// entry.
    async fn payload_readme(payload: &FetchedToolPayload, cas: &impl CasApi) -> String {
        let hash = payload
            .content_map
            .get(mediapm_conductor::tools::PAYLOAD_README_FILE_NAME)
            .expect("the payload README is recorded in the content map")
            .parse::<mediapm_cas::Hash>()
            .expect("the README content-map entry is a CAS hash");
        String::from_utf8(cas.get(hash).await.expect("the README is stored in the CAS").to_vec())
            .expect("the README is UTF-8")
    }

    /// Asserts the payload README's column header names `version` and the
    /// recorded version appears in a row.
    async fn assert_readme_records_version(
        payload: &FetchedToolPayload,
        cas: &impl CasApi,
        version: &str,
    ) {
        let readme = payload_readme(payload, cas).await;
        assert!(
            readme.contains("| path | sha256 | version |"),
            "the README column names the recorded version: {readme}"
        );
        assert!(
            readme.contains(&format!("| {version} |")),
            "a README row carries the recorded canonical version: {readme}"
        );
    }

    /// Builds a minimal zip archive containing one file, for a Fetch source
    /// whose URL extension marks it as an archive.
    ///
    /// Used by the test that drives the macOS base URLs through the seams.
    fn test_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
        use std::io::Write as _;
        use zip::write::SimpleFileOptions;
        let cursor = std::io::Cursor::new(Vec::new());
        let mut writer = zip::ZipWriter::new(cursor);
        let options = SimpleFileOptions::default();
        for (name, content) in entries {
            writer.start_file(*name, options).unwrap();
            writer.write_all(content).unwrap();
        }
        writer.finish().unwrap().into_inner()
    }

    /// Drives the full fetch → process → fetch-feedback wiring for ffmpeg and
    /// asserts the redirect build id the fetch observed reaches
    /// [`FetchedToolPayload::canonical_version`].
    ///
    /// The macOS chain's resolve-time leg is deliberately a *different* value
    /// (`resolvetime-obs`) than the build id the redirecting martin-riedl
    /// permalink serves (`1760000000_N-12345-gabcdef`). Only
    /// `canonical_version_after_fetch` (called at the `provision.rs` fetch
    /// site) can replace the resolve-time leg with the fetched one — so
    /// deleting that call leaves the resolve-time value and this test fails.
    /// macOS-only sources keep the fetch on the local wiremock server and off
    /// the real `FFmpeg-Builds` endpoints.
    #[tokio::test]
    async fn fetch_leg_rewrite_reaches_payload_canonical_version() {
        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();

        let mock_server = MockServer::start().await;
        let build_id = "1760000000_N-12345-gabcdef";
        let payload_bytes = test_zip(&[("ffmpeg", b"fake-ffmpeg-binary")]);
        // For each macOS arch: the permalink 302-redirects to the versioned
        // download (whose path carries the build id), which serves a real zip.
        // No `.sha256` is mounted, so the sibling probe 404s and the bytes are
        // accepted unverified (the documented "verify when served" rule).
        // The client translates our canonical arch labels to the site's
        // vocabulary (`aarch64` -> `arm64`, `x86_64` -> `amd64`) when it
        // builds martin-riedl URLs, so the mocks must answer on the mapped
        // path rather than the canonical one.
        for url_arch in ["arm64", "amd64"] {
            let permalink = format!("/redirect/latest/macos/{url_arch}/snapshot/ffmpeg.zip");
            let versioned = format!("/download/macos/{url_arch}/{build_id}/ffmpeg.zip");
            Mock::given(method("GET"))
                .and(path(permalink))
                .respond_with(
                    ResponseTemplate::new(302).insert_header("location", versioned.as_str()),
                )
                .mount(&mock_server)
                .await;
            Mock::given(method("GET"))
                .and(path(versioned))
                .respond_with(ResponseTemplate::new(200).set_body_bytes(payload_bytes.clone()))
                .mount(&mock_server)
                .await;
        }

        let env_lock = lock_process_env();
        // SAFETY: the env lock the guard holds scopes these process-global
        // seams to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var("MEDIAPM_MARTIN_RIEDL_BASE", mock_server.uri());
            std::env::set_var("MEDIAPM_JELLYFIN_BASE", mock_server.uri());
        }

        // Build the real ffmpeg source set against the seam, then keep only the
        // macOS dual-arch entries so the fetch never touches FFmpeg-Builds'
        // github.com windows/linux legs.
        // No resolved jellyfin fallback in this test: it drives the
        // martin-riedl primary, which the mock answers first. The resolve-time
        // leg is the same `resolvetime-obs` the metadata below records, so the
        // permalink sources carry the identity this resolve declared. The
        // autobuild tag and its asset list only key the FFmpeg-Builds legs,
        // which are retained away below.
        let mut fetch = crate::tools::provider::ffmpeg::sources(
            &VersionSpec::Latest,
            None,
            "resolvetime-obs",
            "autobuild-TEST",
            &[],
        );
        fetch.sources.retain(|source| source.os == "macos");
        assert_eq!(fetch.sources.len(), 2, "expected both macOS arch sources");

        // Resolve-time metadata carries a DIFFERENT macOS leg than the fetch
        // will observe, so only the fetch-feedback rewrite can produce the
        // asserted value.
        let metadata = test_metadata(
            "autobuild-TEST+resolvetime-obs",
            "autobuild-TEST+resolvetime-obs",
            false,
            0,
        );
        let outcome = PreResolveOutcome::Resolved(fetch, metadata);

        let result =
            fetch_and_import_with_resolve_row(&cas, "ffmpeg", &cache, &tracker, outcome).await;

        // SAFETY: same env-lock scope as the sets above.
        unsafe {
            std::env::remove_var("MEDIAPM_MARTIN_RIEDL_BASE");
            std::env::remove_var("MEDIAPM_JELLYFIN_BASE");
        }
        drop(env_lock);

        let payload = result
            .expect("ffmpeg macOS fetch should succeed")
            .expect("ffmpeg should return a payload");

        // The dual-arch rule keys both payloads under arch segments and records
        // the host-arch exec path — confirming this exercised the real chain.
        assert!(
            payload.content_map.contains_key("macos/aarch64/"),
            "dual-arch macOS slot keys the aarch64 payload under an arch segment"
        );
        assert!(
            payload.content_map.contains_key("macos/x86_64/"),
            "dual-arch macOS slot keys the x86_64 payload under an arch segment"
        );
        assert_eq!(
            payload.os_exec_paths.get("macos").map(String::as_str),
            Some(format!("{}/ffmpeg", host_arch_label()).as_str()),
            "os_exec_paths resolves the host-arch macOS payload"
        );

        // THE WIRING UNDER TEST: the build id parsed from the redirect target
        // the fetch actually followed replaces the resolve-time leg.
        assert_eq!(
            payload.canonical_version,
            format!("autobuild-TEST+{build_id}"),
            "the redirect build id the fetch observed must reach the payload's canonical version"
        );
        assert_ne!(
            payload.canonical_version, "autobuild-TEST+resolvetime-obs",
            "the resolve-time leg must have been rewritten away"
        );

        // The README names the version the state records, not a declared candidate.
        assert_readme_records_version(&payload, &cas, &payload.canonical_version).await;
        cache.shutdown().await;
    }

    /// A metadata pass that already named the canonical version keeps it.
    ///
    /// The fetch phase re-derives a canonical version from the bytes it
    /// actually received, which is right when resolution only guessed. A
    /// pre-resolved canonical version is a claim the caller already made, so the
    /// payload must carry it through rather than overwrite it with a second
    /// answer — otherwise the record the sync writes names a build the operator
    /// never resolved.
    ///
    /// The fixture is a fetching tool served by a local host: this is a
    /// property of the payload the fetch produces, and a tool without one has no
    /// answer to preserve.
    #[tokio::test]
    async fn fetch_and_import_with_pre_resolved_canonical_version() {
        let mock_server = MockServer::start().await;
        let binaries = vec![
            ("windows", "fake-windows.bin", &b"fake windows bytes"[..]),
            ("macos", "fake-macos.bin", &b"fake macos bytes"[..]),
            ("linux", "fake-linux.bin", &b"fake linux bytes"[..]),
        ];
        for (_, filename, bytes) in &binaries {
            Mock::given(method("GET"))
                .and(path(format!("/{filename}")))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_bytes(bytes.to_vec())
                        .insert_header("Content-Length", bytes.len().to_string()),
                )
                .mount(&mock_server)
                .await;
        }

        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();

        let fetch = ResolvedToolFetch {
            tool_id: "yt-dlp".to_string(),
            sources: binaries
                .iter()
                .map(|(os, filename, _)| ResolvedSource {
                    os: (*os).to_string(),
                    arch: host_arch_label(),
                    producer: SourceProducer::Fetch {
                        urls: vec![format!(
                            "http://127.0.0.1:{}/{filename}",
                            mock_server.address().port()
                        )],
                    },
                    expected_size: None,
                    size_hint_bytes: None,
                    identity: None,
                    layout: ArchiveLayout::none(),
                })
                .collect(),
        };
        let outcome =
            PreResolveOutcome::Resolved(fetch, test_metadata("", "test-canonical", false, 1));

        let result =
            fetch_and_import_with_resolve_row(&cas, "yt-dlp", &cache, &tracker, outcome).await;
        match result {
            Ok(Some(payload)) => {
                assert_eq!(
                    payload.canonical_version, "test-canonical",
                    "pre-resolved canonical_version should be threaded through",
                );
                assert_eq!(
                    payload.content_map.len(),
                    4,
                    "expected 3 content-map entries plus the payload README"
                );
            }
            Ok(None) => panic!("yt-dlp should return Ok(Some(...)), got Ok(None)"),
            Err(e) => panic!("yt-dlp should succeed, got Err({e:?})"),
        }
        cache.shutdown().await;
    }

    // -- Phase 3: metadata_cached / metadata_fetch_count progress bar tests --

    #[tokio::test]
    async fn resolve_bar_shows_cached_when_metadata_cached() {
        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();
        let (_mock_server, fetch) = mock_fetch_for_tool("media-tagger").await;
        let outcome = PreResolveOutcome::Resolved(fetch, test_metadata("", "v1.0.0", true, 1));
        let result =
            fetch_and_import_with_resolve_row(&cas, "media-tagger", &cache, &tracker, outcome)
                .await;
        assert!(result.is_ok(), "resolve should succeed");

        let ops = tracker.ops();
        assert!(
            ops.iter().any(|op| matches!(
                op,
                ProgressOp::SetSuffixComponents { components } if components.custom == "1 cached"
            )),
            "expected SetSuffixComponents(custom=1 cached) in ops\ngot: {ops:#?}",
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_bar_shows_total_two_when_metadata_fetch_count_two() {
        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();
        let (_mock_server, fetch) = mock_fetch_for_tool("media-tagger").await;
        let outcome = PreResolveOutcome::Resolved(fetch, test_metadata("", "v1.0.0", false, 2));
        let result =
            fetch_and_import_with_resolve_row(&cas, "media-tagger", &cache, &tracker, outcome)
                .await;
        assert!(result.is_ok(), "resolve should succeed");

        let ops = tracker.ops();
        assert!(
            ops.iter().any(|op| matches!(op, ProgressOp::SetTotal { total: 2 })),
            "expected SetTotal total=2 in ops\ngot: {ops:#?}",
        );
        assert!(
            ops.iter().any(|op| matches!(op, ProgressOp::SetPosition { pos: 2 })),
            "expected SetPosition pos=2 in ops\ngot: {ops:#?}",
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn skip_bar_shows_skipped_cached_when_metadata_cached() {
        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();
        let outcome = PreResolveOutcome::Skip {
            human_readable_version: String::new(),
            metadata_cached: true,
            metadata_fetch_count: 1,
        };
        let result =
            fetch_and_import_with_resolve_row(&cas, "test-tool", &cache, &tracker, outcome).await;
        assert!(result.is_ok(), "Skip should return Ok");
        assert!(result.unwrap().is_none(), "Skip should return Ok(None)");

        let ops = tracker.ops();
        assert!(
            ops.iter().any(|op| matches!(
                op,
                ProgressOp::SetSuffixComponents { components }
                    if components.custom == "skipped 1 cached"
            )),
            "expected SetSuffixComponents(custom=skipped 1 cached) in ops\ngot: {ops:#?}",
        );
        assert!(
            ops.contains(&ProgressOp::FinishSuccess),
            "expected FinishSuccess in ops\ngot: {ops:#?}",
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn skip_bar_shows_skipped_when_metadata_not_cached() {
        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();
        let outcome = PreResolveOutcome::Skip {
            human_readable_version: String::new(),
            metadata_cached: false,
            metadata_fetch_count: 1,
        };
        let result =
            fetch_and_import_with_resolve_row(&cas, "test-tool", &cache, &tracker, outcome).await;
        assert!(result.is_ok(), "Skip should return Ok");
        assert!(result.unwrap().is_none(), "Skip should return Ok(None)");

        let ops = tracker.ops();
        assert!(
            ops.iter().any(|op| matches!(
                op,
                ProgressOp::SetSuffixComponents { components }
                    if components.custom == "skipped"
            )),
            "expected SetSuffixComponents(custom=skipped) in ops\ngot: {ops:#?}",
        );
        assert!(
            ops.contains(&ProgressOp::FinishSuccess),
            "expected FinishSuccess in ops\ngot: {ops:#?}",
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_bar_no_cached_message_when_not_cached() {
        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();
        let (_mock_server, fetch) = mock_fetch_for_tool("media-tagger").await;
        let outcome = PreResolveOutcome::Resolved(fetch, test_metadata("", "v1.0.0", false, 1));
        let result =
            fetch_and_import_with_resolve_row(&cas, "media-tagger", &cache, &tracker, outcome)
                .await;
        assert!(result.is_ok(), "resolve should succeed");

        let ops = tracker.ops();
        assert!(
            !ops.iter().any(|op| matches!(
                op,
                ProgressOp::SetSuffixComponents { components } if components.custom == "cached"
            )),
            "unexpected SetSuffixComponents(custom=cached) in ops\ngot: {ops:#?}",
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_bar_zero_metadata_fetch_count_uses_min_one() {
        // Regression: resolve bar with metadata_fetch_count=0 gets total=0
        // (indeterminate bar — set_suffix_components works correctly after
        // disabled flag was moved out of the total==0 proxy check).
        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();
        let (_mock_server, fetch) = mock_fetch_for_tool("media-tagger").await;
        let outcome = PreResolveOutcome::Resolved(fetch, test_metadata("", "v1.0.0", false, 0));
        let result =
            fetch_and_import_with_resolve_row(&cas, "media-tagger", &cache, &tracker, outcome)
                .await;
        assert!(result.is_ok(), "resolve should succeed");

        let ops = tracker.ops();
        assert!(
            ops.iter().any(|op| matches!(op, ProgressOp::AddBar { total: 0, .. })),
            "expected AddBar total=0 in ops\ngot: {ops:#?}",
        );
        assert!(
            ops.iter().any(|op| matches!(op, ProgressOp::SetPosition { pos: 0 })),
            "expected SetPosition pos=0 in ops\ngot: {ops:#?}",
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_bar_cached_two_shows_cached_two() {
        // Regression: resolve bar with metadata_cached=true and
        // metadata_fetch_count=2 (a two-lookup resolve, as ffmpeg's own count
        // was before the jellyfin fallback reads were added) must show the
        // "2 cached" status list (not bare "cached" without count).
        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();
        let (_mock_server, fetch) = mock_fetch_for_tool("media-tagger").await;
        let outcome = PreResolveOutcome::Resolved(fetch, test_metadata("", "v1.0.0", true, 2));
        let result =
            fetch_and_import_with_resolve_row(&cas, "media-tagger", &cache, &tracker, outcome)
                .await;
        assert!(result.is_ok(), "resolve should succeed");

        let ops = tracker.ops();
        assert!(
            ops.iter().any(|op| matches!(op, ProgressOp::SetTotal { total: 2 })),
            "expected SetTotal total=2 in ops\ngot: {ops:#?}",
        );
        assert!(
            ops.iter().any(|op| matches!(op, ProgressOp::SetPosition { pos: 2 })),
            "expected SetPosition pos=2 in ops\ngot: {ops:#?}",
        );
        assert!(
            ops.iter().any(|op| matches!(
                op,
                ProgressOp::SetSuffixComponents { components } if components.custom == "2 cached"
            )),
            "expected SetSuffixComponents(custom=2 cached) in ops\ngot: {ops:#?}",
        );
        // Also verify bare "cached" (without count) never appears.
        assert!(
            !ops.iter().any(|op| matches!(
                op,
                ProgressOp::SetSuffixComponents { components } if components.custom == "cached"
            )),
            "unexpected SetSuffixComponents(custom=cached) in ops\ngot: {ops:#?}",
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn skip_bar_shows_skipped_cached_two() {
        // Regression: skip bar with metadata_cached=true and
        // metadata_fetch_count=2 must show "skipped 2 cached" and fill the
        // bar to position = total.
        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();
        let outcome = PreResolveOutcome::Skip {
            human_readable_version: "v1.0.0".to_string(),
            metadata_cached: true,
            metadata_fetch_count: 2,
        };
        let result =
            fetch_and_import_with_resolve_row(&cas, "test-tool", &cache, &tracker, outcome).await;
        assert!(result.is_ok(), "Skip should return Ok");
        assert!(result.unwrap().is_none(), "Skip should return Ok(None)");

        let ops = tracker.ops();
        assert!(
            ops.iter().any(|op| matches!(op, ProgressOp::SetTotal { total: 2 })),
            "expected SetTotal total=2 in ops\ngot: {ops:#?}",
        );
        assert!(
            ops.iter().any(|op| matches!(op, ProgressOp::SetPosition { pos: 2 })),
            "expected SetPosition pos=2 in ops\ngot: {ops:#?}",
        );
        assert!(
            ops.iter().any(|op| matches!(
                op,
                ProgressOp::SetSuffixComponents { components }
                    if components.custom == "skipped 2 cached"
            )),
            "expected SetSuffixComponents(custom=skipped 2 cached) in ops\ngot: {ops:#?}",
        );
        assert!(
            ops.contains(&ProgressOp::FinishSuccess),
            "expected FinishSuccess in ops\ngot: {ops:#?}",
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn skip_bar_zero_metadata_fetch_count_uses_min_one() {
        // Regression: skip bar with metadata_fetch_count=0 uses total=0
        // (indeterminate bar — set_suffix_components works correctly).
        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();
        let outcome = PreResolveOutcome::Skip {
            human_readable_version: String::new(),
            metadata_cached: false,
            metadata_fetch_count: 0,
        };
        let result =
            fetch_and_import_with_resolve_row(&cas, "test-tool", &cache, &tracker, outcome).await;
        assert!(result.is_ok(), "Skip should return Ok");
        assert!(result.unwrap().is_none(), "Skip should return Ok(None)");

        let ops = tracker.ops();
        assert!(
            ops.iter().any(|op| matches!(op, ProgressOp::AddBar { total: 0, .. })),
            "expected AddBar total=0 in ops\ngot: {ops:#?}",
        );
        assert!(
            ops.iter().any(|op| matches!(op, ProgressOp::SetPosition { pos: 0 })),
            "expected SetPosition pos=1 in ops\ngot: {ops:#?}",
        );
        assert!(
            ops.iter().any(|op| matches!(
                op,
                ProgressOp::SetSuffixComponents { components }
                    if components.custom == "skipped"
            )),
            "expected SetSuffixComponents(custom=skipped) in ops\ngot: {ops:#?}",
        );
        assert!(
            ops.contains(&ProgressOp::FinishSuccess),
            "expected FinishSuccess in ops\ngot: {ops:#?}",
        );
        cache.shutdown().await;
    }

    #[test]
    fn infer_archive_format_recognises_zip() {
        assert!(infer_archive_format("https://example.com/file.zip").is_some());
        assert!(infer_archive_format("https://example.com/file.zip?query=1").is_some());
    }

    #[test]
    fn infer_archive_format_recognises_tar_gz() {
        assert!(infer_archive_format("https://example.com/file.tar.gz").is_some());
        assert!(infer_archive_format("https://example.com/file.tgz").is_some());
    }

    #[test]
    fn infer_archive_format_recognises_tar_xz() {
        assert!(infer_archive_format("https://example.com/file.tar.xz").is_some());
    }

    #[test]
    fn infer_archive_format_rejects_binary_urls() {
        assert!(infer_archive_format("https://example.com/ffmpeg-linux-amd64").is_none());
        assert!(infer_archive_format("https://example.com/ffmpeg.exe").is_none());
    }

    #[test]
    fn infer_archive_format_empty_url_returns_none() {
        assert!(infer_archive_format("").is_none());
    }

    #[test]
    fn is_archive_source_fetch_zip_returns_true() {
        let producer =
            SourceProducer::Fetch { urls: vec!["https://example.com/tool.zip".to_string()] };
        assert!(is_archive_source(&producer));
    }

    #[test]
    fn is_archive_source_fetch_binary_returns_false() {
        let producer = SourceProducer::Fetch {
            urls: vec!["https://example.com/tool-linux-amd64".to_string()],
        };
        assert!(!is_archive_source(&producer));
    }

    #[test]
    fn is_archive_source_no_urls_returns_false() {
        let producer = SourceProducer::Fetch { urls: vec![] };
        assert!(!is_archive_source(&producer));
    }

    #[test]
    fn total_process_items_three_sources_three_archives() {
        let fetch = ResolvedToolFetch {
            tool_id: "ffmpeg".to_string(),
            sources: vec![
                ResolvedSource {
                    os: "linux".to_string(),
                    arch: host_arch_label(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/ffmpeg-linux.zip".to_string()],
                    },
                    expected_size: None,
                    size_hint_bytes: None,
                    identity: None,
                    layout: ArchiveLayout::none(),
                },
                ResolvedSource {
                    os: "macos".to_string(),
                    arch: host_arch_label(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/ffmpeg-macos.zip".to_string()],
                    },
                    expected_size: None,
                    size_hint_bytes: None,
                    identity: None,
                    layout: ArchiveLayout::none(),
                },
                ResolvedSource {
                    os: "windows".to_string(),
                    arch: host_arch_label(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/ffmpeg-windows.zip".to_string()],
                    },
                    expected_size: None,
                    size_hint_bytes: None,
                    identity: None,
                    layout: ArchiveLayout::none(),
                },
            ],
        };
        let total: u64 = fetch
            .sources
            .iter()
            .map(|s| if is_archive_source(&s.producer) { 2u64 } else { 1u64 })
            .sum();
        assert_eq!(total, 6, "3 archive sources should produce 6 process items");
    }

    #[test]
    fn total_process_items_mixed_archives_and_binaries() {
        let fetch = ResolvedToolFetch {
            tool_id: "mixed".to_string(),
            sources: vec![
                ResolvedSource {
                    os: "linux".to_string(),
                    arch: host_arch_label(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/tool-linux.zip".to_string()],
                    },
                    expected_size: None,
                    size_hint_bytes: None,
                    identity: None,
                    layout: ArchiveLayout::none(),
                },
                ResolvedSource {
                    os: "macos".to_string(),
                    arch: host_arch_label(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/tool-macos".to_string()],
                    },
                    expected_size: None,
                    size_hint_bytes: None,
                    identity: None,
                    layout: ArchiveLayout::none(),
                },
                ResolvedSource {
                    os: "windows".to_string(),
                    arch: host_arch_label(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/tool-windows".to_string()],
                    },
                    expected_size: None,
                    size_hint_bytes: None,
                    identity: None,
                    layout: ArchiveLayout::none(),
                },
            ],
        };
        let total: u64 = fetch
            .sources
            .iter()
            .map(|s| if is_archive_source(&s.producer) { 2u64 } else { 1u64 })
            .sum();
        // 1 archive (2) + 2 binaries (1 each) = 4
        assert_eq!(total, 4, "mixed sources should produce correct process total");
    }

    // -- Expected-size prefetch tests --

    /// Builds one `Fetch`-producer source pointing at `url`, so the prefetch
    /// probe has exactly one candidate to request.
    fn source_with_url(url: &str) -> ResolvedSource {
        ResolvedSource {
            os: "macos".to_string(),
            arch: "aarch64".to_string(),
            producer: SourceProducer::Fetch { urls: vec![url.to_string()] },
            expected_size: None,
            size_hint_bytes: None,
            identity: None,
            layout: ArchiveLayout::none(),
        }
    }

    /// The prefetch asks with the method the fetch uses. martin-riedl answers
    /// `HEAD` with 404 and serves only `GET`, so a `HEAD`-only probe left its
    /// sources with no byte total and the fetch bar had to wait for the
    /// response. A `206` carries the full size in `Content-Range`, not in
    /// `Content-Length` (which is the one-byte range).
    #[tokio::test]
    async fn prefetch_reads_the_total_from_content_range_when_the_host_rejects_head() {
        use wiremock::matchers::{header, method};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("HEAD")).respond_with(ResponseTemplate::new(404)).mount(&server).await;
        Mock::given(method("GET"))
            .and(header("range", "bytes=0-0"))
            .respond_with(
                ResponseTemplate::new(206)
                    .insert_header("content-range", "bytes 0-0/41943040")
                    .set_body_bytes(b"x".as_slice()),
            )
            .mount(&server)
            .await;

        let mut sources = vec![source_with_url(&format!("{}/ffmpeg.zip", server.uri()))];
        prefetch_expected_sizes(&mut sources).await;

        assert_eq!(
            sources[0].expected_size,
            Some(41_943_040),
            "a 206 answers with the payload total in Content-Range"
        );
    }

    /// A host that ignores the range answers `200`, where `Content-Length` is
    /// the payload total.
    #[tokio::test]
    async fn prefetch_reads_the_total_from_content_length_when_the_range_is_ignored() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![0_u8; 2048]))
            .mount(&server)
            .await;

        let mut sources = vec![source_with_url(&format!("{}/deno.zip", server.uri()))];
        prefetch_expected_sizes(&mut sources).await;

        assert_eq!(sources[0].expected_size, Some(2048), "a 200 answers with the payload total");
    }

    /// The prefetch stays best-effort: a refusal records nothing and never
    /// panics, exactly as a failed `HEAD` did.
    #[tokio::test]
    async fn prefetch_records_nothing_for_a_refused_source() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET")).respond_with(ResponseTemplate::new(404)).mount(&server).await;

        let mut sources = vec![source_with_url(&format!("{}/gone.zip", server.uri()))];
        prefetch_expected_sizes(&mut sources).await;

        assert_eq!(sources[0].expected_size, None, "a refusal leaves the size unknown");
    }

    /// A silent failure leaves an already-known size alone, which is the "stays
    /// as it was" half of the contract that seeding `None` cannot observe.
    #[tokio::test]
    async fn prefetch_preserves_a_known_size_when_the_probe_fails() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET")).respond_with(ResponseTemplate::new(404)).mount(&server).await;

        let mut sources = vec![source_with_url(&format!("{}/gone.zip", server.uri()))];
        sources[0].expected_size = Some(999);
        prefetch_expected_sizes(&mut sources).await;

        assert_eq!(
            sources[0].expected_size,
            Some(999),
            "a failed probe must not clear a size recorded earlier"
        );
    }

    /// Concurrent probes overlap (barrier proves it), stay within the default
    /// per-host cap (4), and results are attached back in original source order.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn prefetch_probes_overlap_are_bounded_and_preserve_source_order() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let arrived = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(tokio::sync::Barrier::new(4));
        let server = tokio::spawn({
            let in_flight = Arc::clone(&in_flight);
            let max_in_flight = Arc::clone(&max_in_flight);
            let arrived = Arc::clone(&arrived);
            let barrier = Arc::clone(&barrier);
            async move {
                loop {
                    let Ok((mut socket, _)) = listener.accept().await else {
                        break;
                    };
                    let in_flight = Arc::clone(&in_flight);
                    let max_in_flight = Arc::clone(&max_in_flight);
                    let arrived = Arc::clone(&arrived);
                    let barrier = Arc::clone(&barrier);
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 4096];
                        let mut read = 0usize;
                        loop {
                            let n = socket.read(&mut buf[read..]).await.unwrap_or(0);
                            if n == 0 {
                                break;
                            }
                            read += n;
                            if buf[..read].windows(4).any(|w| w == b"\r\n\r\n") {
                                break;
                            }
                            if read == buf.len() {
                                buf.resize(buf.len() * 2, 0);
                            }
                        }
                        let request = String::from_utf8_lossy(&buf[..read]);
                        let path = request
                            .lines()
                            .next()
                            .unwrap_or("")
                            .split_whitespace()
                            .nth(1)
                            .unwrap_or("/");
                        let size: u64 = path.trim_start_matches('/').parse().unwrap_or(1024);

                        let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        max_in_flight.fetch_max(now, Ordering::SeqCst);
                        let arrival = arrived.fetch_add(1, Ordering::SeqCst) + 1;
                        if arrival <= 4 {
                            // Proves overlap: a serial implementation never issues
                            // four requests at once and would deadlock here.
                            barrier.wait().await;
                        }

                        let body_len = usize::try_from(size).expect("test body size fits usize");
                        let body = vec![b'x'; body_len];
                        let response = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = socket.write_all(response.as_bytes()).await;
                        let _ = socket.write_all(&body).await;
                        let _ = socket.shutdown().await;
                        in_flight.fetch_sub(1, Ordering::SeqCst);
                    });
                }
            }
        });

        let sizes = [100u64, 200, 300, 400, 500, 600];
        let mut sources: Vec<_> =
            sizes.iter().map(|size| source_with_url(&format!("http://{addr}/{size}"))).collect();

        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            prefetch_expected_sizes(&mut sources),
        )
        .await
        .expect("concurrent probes must not deadlock on the barrier");

        let got: Vec<Option<u64>> = sources.iter().map(|s| s.expected_size).collect();
        assert_eq!(
            got,
            sizes.iter().copied().map(Some).collect::<Vec<_>>(),
            "results keep source order"
        );
        let observed_max = max_in_flight.load(Ordering::SeqCst);
        assert!(observed_max >= 4, "four probes must overlap, observed max {observed_max}");
        assert!(
            observed_max <= 4,
            "prefetch must not exceed the per-host cap (4), observed max {observed_max}"
        );

        server.abort();
    }

    /// A failed probe does not block peers and the original source order is
    /// preserved (one failure mixed with successes).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prefetch_failure_does_not_block_peers_and_preserves_order() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ok-100"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b'a'; 100]))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/fail"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/ok-300"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b'c'; 300]))
            .mount(&server)
            .await;

        let mut sources = vec![
            source_with_url(&format!("{}/ok-100", server.uri())),
            source_with_url(&format!("{}/fail", server.uri())),
            source_with_url(&format!("{}/ok-300", server.uri())),
        ];

        prefetch_expected_sizes(&mut sources).await;

        assert_eq!(sources[0].expected_size, Some(100));
        assert_eq!(sources[1].expected_size, None, "failed probe leaves size unknown");
        assert_eq!(sources[2].expected_size, Some(300), "peer success is preserved");
    }

    /// The configured source-fetch concurrency is respected (and still capped
    /// below the host-gate limit when the configured value is lower).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prefetch_respects_configured_source_fetch_concurrency() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let arrived = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let server = tokio::spawn({
            let in_flight = Arc::clone(&in_flight);
            let max_in_flight = Arc::clone(&max_in_flight);
            let arrived = Arc::clone(&arrived);
            let barrier = Arc::clone(&barrier);
            async move {
                loop {
                    let Ok((mut socket, _)) = listener.accept().await else {
                        break;
                    };
                    let in_flight = Arc::clone(&in_flight);
                    let max_in_flight = Arc::clone(&max_in_flight);
                    let arrived = Arc::clone(&arrived);
                    let barrier = Arc::clone(&barrier);
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 4096];
                        let mut read = 0usize;
                        loop {
                            let n = socket.read(&mut buf[read..]).await.unwrap_or(0);
                            if n == 0 {
                                break;
                            }
                            read += n;
                            if buf[..read].windows(4).any(|w| w == b"\r\n\r\n") {
                                break;
                            }
                            if read == buf.len() {
                                buf.resize(buf.len() * 2, 0);
                            }
                        }
                        let request = String::from_utf8_lossy(&buf[..read]);
                        let path = request
                            .lines()
                            .next()
                            .unwrap_or("")
                            .split_whitespace()
                            .nth(1)
                            .unwrap_or("/");
                        let size: u64 = path.trim_start_matches('/').parse().unwrap_or(1024);

                        let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        max_in_flight.fetch_max(now, Ordering::SeqCst);
                        let arrival = arrived.fetch_add(1, Ordering::SeqCst) + 1;
                        if arrival <= 2 {
                            barrier.wait().await;
                        }

                        let body_len = usize::try_from(size).expect("test body size fits usize");
                        let body = vec![b'x'; body_len];
                        let response = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = socket.write_all(response.as_bytes()).await;
                        let _ = socket.write_all(&body).await;
                        let _ = socket.shutdown().await;
                        in_flight.fetch_sub(1, Ordering::SeqCst);
                    });
                }
            }
        });

        let sizes = [10u64, 20, 30, 40];
        let mut sources: Vec<_> =
            sizes.iter().map(|size| source_with_url(&format!("http://{addr}/{size}"))).collect();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            prefetch_expected_sizes_with_cap(&mut sources, 2),
        )
        .await
        .expect("concurrent probes must not deadlock on the barrier");

        let got: Vec<Option<u64>> = sources.iter().map(|s| s.expected_size).collect();
        assert_eq!(
            got,
            sizes.iter().copied().map(Some).collect::<Vec<_>>(),
            "results keep source order"
        );
        let observed_max = max_in_flight.load(Ordering::SeqCst);
        assert!(observed_max >= 2, "two probes must overlap, observed max {observed_max}");
        assert!(
            observed_max <= 2,
            "prefetch must respect configured source-fetch concurrency (2), observed max {observed_max}"
        );

        server.abort();
    }

    struct BlockingProbeServer {
        addr: std::net::SocketAddr,
        probe_arrived: Arc<std::sync::atomic::AtomicBool>,
        download_arrived: Arc<std::sync::atomic::AtomicBool>,
        probe_requests: Arc<std::sync::atomic::AtomicUsize>,
        release_probe_tx: tokio::sync::oneshot::Sender<()>,
        download_seen_rx: tokio::sync::mpsc::Receiver<()>,
        server: tokio::task::JoinHandle<()>,
    }

    async fn spawn_blocking_probe_server() -> BlockingProbeServer {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let probe_arrived = Arc::new(AtomicBool::new(false));
        let download_arrived = Arc::new(AtomicBool::new(false));
        let probe_requests = Arc::new(AtomicUsize::new(0));
        let (release_probe_tx, release_probe_rx) = tokio::sync::oneshot::channel::<()>();
        let release_probe_rx = Arc::new(tokio::sync::Mutex::new(Some(release_probe_rx)));
        let (download_seen_tx, download_seen_rx) = tokio::sync::mpsc::channel::<()>(4);
        let server = tokio::spawn({
            let probe_arrived = Arc::clone(&probe_arrived);
            let download_arrived = Arc::clone(&download_arrived);
            let probe_requests = Arc::clone(&probe_requests);
            let release_probe_rx = Arc::clone(&release_probe_rx);
            async move {
                loop {
                    let Ok((mut socket, _)) = listener.accept().await else {
                        break;
                    };
                    let probe_arrived = Arc::clone(&probe_arrived);
                    let download_arrived = Arc::clone(&download_arrived);
                    let probe_requests = Arc::clone(&probe_requests);
                    let release_probe_rx = Arc::clone(&release_probe_rx);
                    let download_seen_tx = download_seen_tx.clone();
                    tokio::spawn(async move {
                        let mut buf = vec![0_u8; 4096];
                        let mut read = 0_usize;
                        loop {
                            let n = socket.read(&mut buf[read..]).await.unwrap_or(0);
                            if n == 0 {
                                break;
                            }
                            read += n;
                            if buf[..read].windows(4).any(|w| w == b"\r\n\r\n") {
                                break;
                            }
                            if read == buf.len() {
                                buf.resize(buf.len() * 2, 0);
                            }
                        }
                        let request = String::from_utf8_lossy(&buf[..read]).to_ascii_lowercase();
                        if request.contains("range: bytes=0-0") {
                            probe_requests.fetch_add(1, Ordering::SeqCst);
                            probe_arrived.store(true, Ordering::SeqCst);
                            let rx = release_probe_rx.lock().await.take();
                            if let Some(rx) = rx {
                                let _ = rx.await;
                            }
                            let response = "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-0/19\r\nContent-Length: 1\r\nConnection: close\r\n\r\n";
                            let _ = socket.write_all(response.as_bytes()).await;
                            let _ = socket.write_all(b"x").await;
                        } else {
                            download_arrived.store(true, Ordering::SeqCst);
                            let _ = download_seen_tx.send(()).await;
                            let payload = b"fake-binary-payload";
                            let response = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/octet-stream\r\nConnection: close\r\n\r\n",
                                payload.len()
                            );
                            let _ = socket.write_all(response.as_bytes()).await;
                            let _ = socket.write_all(payload).await;
                        }
                        let _ = socket.shutdown().await;
                    });
                }
            }
        });
        BlockingProbeServer {
            addr,
            probe_arrived,
            download_arrived,
            probe_requests,
            release_probe_tx,
            download_seen_rx,
            server,
        }
    }

    /// Payload fetch starts before the size prefetch probe completes (overlap),
    /// while prefetch results are still recorded before derived work. The probe is
    /// a ranged GET that blocks until the download has arrived; the download is a
    /// plain GET served immediately, so a sequential prefetch-then-fetch would
    /// deadlock waiting for the probe.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fetch_overlaps_size_prefetch_and_records_probed_size() {
        use std::sync::atomic::Ordering;

        let BlockingProbeServer {
            addr,
            probe_arrived,
            download_arrived,
            probe_requests,
            release_probe_tx,
            mut download_seen_rx,
            server,
        } = spawn_blocking_probe_server().await;
        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();
        let fetch = ResolvedToolFetch {
            tool_id: "yt-dlp".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: host_arch_label(),
                producer: SourceProducer::Fetch {
                    urls: vec![format!("http://{addr}/payload.bin")],
                },
                expected_size: None,
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };
        let outcome =
            PreResolveOutcome::Resolved(fetch, test_metadata("", "test-canonical", false, 1));
        let provision =
            fetch_and_import_with_resolve_row(&cas, "yt-dlp", &cache, &tracker, outcome);
        let controller = async {
            tokio::time::timeout(std::time::Duration::from_secs(5), download_seen_rx.recv())
                .await
                .expect("payload download should start while prefetch probe is blocked")
                .expect("download signal");
            // The probe and the download are issued concurrently, but either TCP
            // connection may reach the server first. The download signal proves the
            // download started before the blocked probe was released; the probe may
            // still be in flight when that signal is observed.
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while !probe_arrived.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("prefetch probe must have started");
            assert!(download_arrived.load(Ordering::SeqCst), "payload download must have started");
            let _ = release_probe_tx.send(());
        };
        let (result, ()) = tokio::join!(provision, controller);
        match result {
            Ok(Some(payload)) => {
                assert_eq!(payload.canonical_version, "test-canonical");
                assert_eq!(probe_requests.load(Ordering::SeqCst), 1, "one probe per lookup");
            }
            Ok(None) => panic!("expected provisioned payload"),
            Err(e) => panic!("provision should succeed: {e:?}"),
        }
        server.abort();
        cache.shutdown().await;
    }

    // -- Progress bar label format tests (shortened phases + version) --

    async fn label_setup()
    -> (impl CasApi, UserLevelCache, RecordingProgressTracker, mediapm_utils::temp::ManagedTempDir)
    {
        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache =
            Cache::open(tmp.path(), &CacheTtls::default().domains()).await.expect("cache open");
        let cache = UserLevelCache::from_cache(cache);
        let tracker = RecordingProgressTracker::new();
        (cas, cache, tracker, tmp)
    }

    #[tokio::test]
    async fn resolve_bar_label_includes_version() {
        let (cas, cache, tracker, _tmp) = label_setup().await;
        let (_mock_server, fetch) = mock_fetch_for_tool("media-tagger").await;
        let outcome = PreResolveOutcome::Resolved(fetch, test_metadata("v7.1", "v7.1", false, 1));
        let result =
            fetch_and_import_with_resolve_row(&cas, "media-tagger", &cache, &tracker, outcome)
                .await;
        assert!(result.is_ok(), "resolve should succeed");

        let ops = tracker.ops();
        assert!(
            ops.iter().any(|op| matches!(
                op,
                ProgressOp::SetPrefixComponents { version, phase, .. }
                    if version.contains("v7.1") && phase == "res"
            )),
            "expected the resolve row's prefix to carry 'v7.1' and the [res] phase in ops\ngot: {ops:#?}",
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_bar_label_omits_version_when_empty() {
        let (cas, cache, tracker, _tmp) = label_setup().await;
        let (_mock_server, fetch) = mock_fetch_for_tool("media-tagger").await;
        let outcome = PreResolveOutcome::Resolved(fetch, test_metadata("", "v1.0.0", false, 1));
        let result =
            fetch_and_import_with_resolve_row(&cas, "media-tagger", &cache, &tracker, outcome)
                .await;
        assert!(result.is_ok(), "resolve should succeed");

        let ops = tracker.ops();
        assert!(
            ops.iter().any(|op| matches!(
                op,
                ProgressOp::AddBar { label, .. } if label == "media-tagger [res]"
            )),
            "expected AddBar label exactly 'media-tagger [res]' in ops\ngot: {ops:#?}",
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn skip_bar_label_includes_version() {
        let (cas, cache, tracker, _tmp) = label_setup().await;
        let outcome = PreResolveOutcome::Skip {
            human_readable_version: "v7.1".to_string(),
            metadata_cached: false,
            metadata_fetch_count: 1,
        };
        let result =
            fetch_and_import_with_resolve_row(&cas, "test-tool", &cache, &tracker, outcome).await;
        assert!(result.is_ok(), "Skip should return Ok");
        assert!(result.unwrap().is_none(), "Skip should return Ok(None)");

        let ops = tracker.ops();
        assert!(
            ops.iter().any(|op| matches!(
                op,
                ProgressOp::SetPrefixComponents { version, phase, .. }
                    if version.contains("v7.1") && phase == "res"
            )),
            "expected the resolve row's prefix to carry 'v7.1' and the [res] phase in ops\ngot: {ops:#?}",
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolve_bar_label_uses_shortened_phases() {
        let (cas, cache, tracker, _tmp) = label_setup().await;
        let (_mock_server, fetch) = mock_fetch_for_tool("media-tagger").await;
        let outcome = PreResolveOutcome::Resolved(fetch, test_metadata("", "v1.0.0", false, 1));
        let result =
            fetch_and_import_with_resolve_row(&cas, "media-tagger", &cache, &tracker, outcome)
                .await;
        assert!(result.is_ok(), "resolve should succeed");

        let ops = tracker.ops();
        // AddBar labels must use shortened phase names.
        assert!(
            ops.iter().any(|op| matches!(
                op,
                ProgressOp::AddBar { label, .. } if label.contains("[res]")
            )),
            "expected [res] in ops\ngot: {ops:#?}",
        );
        assert!(
            !ops.iter().any(|op| matches!(
                op,
                ProgressOp::AddBar { label, .. } if label.contains("[resolve]")
            )),
            "unexpected [resolve] in ops\ngot: {ops:#?}",
        );
        // Fetch and process bars also use shortened names when present.
        assert!(
            !ops.iter().any(|op| matches!(
                op,
                ProgressOp::AddBar { label, .. } if label.contains("[fetch]")
            )),
            "unexpected [fetch] in ops\ngot: {ops:#?}",
        );
        assert!(
            !ops.iter().any(|op| matches!(
                op,
                ProgressOp::AddBar { label, .. } if label.contains("[process]")
            )),
            "unexpected [process] in ops\ngot: {ops:#?}",
        );
        cache.shutdown().await;
    }

    /// Progress labels show the `SemVer` version without build metadata (spec R4).
    ///
    /// `media-tagger` reports `0.0.0+<build hash>`; the hash is provider/state
    /// material and eats the prefix budget, which is what made two rows of the
    /// same tool truncate to different lengths.
    #[tokio::test]
    async fn resolve_bar_label_strips_build_metadata() {
        let (cas, cache, tracker, _tmp) = label_setup().await;
        let (_mock_server, fetch) = mock_fetch_for_tool("media-tagger").await;
        let outcome = PreResolveOutcome::Resolved(
            fetch,
            test_metadata("0.0.0+cfa32c3182b", "0.0.0+cfa32c3182b", false, 1),
        );
        let result =
            fetch_and_import_with_resolve_row(&cas, "media-tagger", &cache, &tracker, outcome)
                .await;
        assert!(result.is_ok(), "resolve should succeed");

        let ops = tracker.ops();
        let recorded: Vec<String> = ops
            .iter()
            .filter_map(|op| match op {
                ProgressOp::SetPrefixComponents { version, .. } => Some(version.clone()),
                ProgressOp::AddBar { label, .. } => Some(label.clone()),
                _ => None,
            })
            .collect();
        assert!(
            recorded.iter().any(|r| r.contains("0.0.0")),
            "the label must still carry the version; recorded: {recorded:?}"
        );
        assert!(
            recorded.iter().all(|r| !r.contains("cfa32c3182b")),
            "progress labels must not carry build metadata (spec R4); recorded: {recorded:?}"
        );
        cache.shutdown().await;
    }

    /// The process phase's skipped-entry warning reaches the sync report, not
    /// only [`ProvisionResult::warnings`](mediapm_conductor::tools::provider::ProvisionResult).
    ///
    /// The payload is produced by the real fetch/process pipeline from a stub
    /// archive holding one symlink, then applied by the reconcile pass's
    /// [`apply_entry_outcome`]. That covers both hops at once: the merge into
    /// [`FetchedToolPayload::warnings`] here and the append into
    /// [`ToolSyncReport::warnings`] in the sync module.
    #[tokio::test]
    async fn process_warning_reaches_the_sync_report() {
        use std::io::Write as _;

        use crate::conductor_bridge::sync::{
            EntryKind, EntryOutcome, OverallProgress, ProvisionEntry, ToolDeployments,
            ToolSyncReport, apply_entry_outcome,
        };
        use crate::config::ToolRequirement;
        use crate::output::{ProgressBarApi, ProgressScreen};
        use mediapm_conductor::NickelDocument;
        use zip::write::SimpleFileOptions;

        fn zip(entries: &[(&str, &[u8], u32)]) -> Vec<u8> {
            let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
            for (name, body, mode) in entries {
                let options = SimpleFileOptions::default()
                    .system(zip::System::Unix)
                    .external_attributes(*mode << 16);
                writer.start_file(*name, options).expect("zip entry");
                writer.write_all(body).expect("zip body");
            }
            writer.finish().expect("zip finish").into_inner()
        }

        let archive = zip(&[
            ("ffmpeg-8.0/bin/ffmpeg", b"ffmpeg-binary", 0o100_755),
            ("ffmpeg-8.0/lib/libavcodec.so.61", b"codec", 0o100_755),
            ("ffmpeg-8.0/lib/libavcodec.so", b"", 0o120_777),
        ]);
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ffmpeg-shared.zip"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(archive.clone()))
            .mount(&mock_server)
            .await;

        let cas = new_in_memory_cas();
        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let cache = Cache::open(tmp.path(), &[CacheTtls::default().content_domain()])
            .await
            .expect("cache open");
        let cache = UserLevelCache::from_cache(cache);

        let fetch = ResolvedToolFetch {
            tool_id: "ffmpeg".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Fetch {
                    urls: vec![format!("{}/ffmpeg-shared.zip", mock_server.uri())],
                },
                expected_size: Some(archive.len() as u64),
                size_hint_bytes: None,
                identity: None,
                layout: crate::tools::provider::ffmpeg::FFMPEG_BUILDS_LAYOUT,
            }],
        };
        let outcome =
            PreResolveOutcome::Resolved(fetch, test_metadata("2025.07.15", "abc", true, 1));

        let screen = ProgressScreen::disabled();
        let payload = fetch_and_import_with_resolve_row(&cas, "ffmpeg", &cache, &screen, outcome)
            .await
            .expect("the stub archive provisions")
            .expect("ffmpeg yields a payload");
        assert_eq!(
            payload.warnings,
            vec!["tool ffmpeg: skipped 1 link or special archive entries".to_string()],
            "the process phase reports the skipped link on the payload"
        );

        let bar: Arc<dyn ProgressBarApi> = Arc::new(screen.add_bar(0, "fetched"));
        let progress = OverallProgress::new(&bar);
        let entry = ProvisionEntry {
            tool_id: "ffmpeg".to_string(),
            tool_requirement: ToolRequirement::default(),
            kind: EntryKind::Explicit,
        };
        let mut generated_doc = NickelDocument::default();
        let mut report = ToolSyncReport::default();
        let mut live_state = std::collections::HashMap::new();
        apply_entry_outcome(
            &entry,
            EntryOutcome::Fetched { tool_id: "ffmpeg".to_string(), payload },
            &mut generated_doc,
            &ToolDeployments::empty(),
            &mut report,
            &mut live_state,
            0,
            &progress,
        );

        assert_eq!(
            report.warnings,
            vec!["tool ffmpeg: skipped 1 link or special archive entries".to_string()],
            "exactly the one process warning reaches the report"
        );
        cache.shutdown().await;
    }

    /// A stale metadata entry served after a failed request reaches the sync
    /// report, not only the resolve metadata.
    ///
    /// The real resolve reads a stale metadata entry, its GitHub API request
    /// fails, and the stale tag is served with one warning. The real
    /// fetch/process pipeline then produces the payload from that tag's
    /// stubbed asset URLs, and the apply pass appends the warning to the
    /// report: every hop is production code except the HTTP answers.
    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "the test provisions the real resolve, fetch, process, and apply path end to end; splitting it would hide which hop a failure came from"
    )]
    async fn served_stale_metadata_warning_reaches_the_sync_report() {
        use crate::conductor_bridge::sync::{
            EntryKind, EntryOutcome, OverallProgress, ProvisionEntry, ToolDeployments,
            ToolSyncReport, apply_entry_outcome,
        };
        use crate::config::ToolRequirement;
        use crate::output::{ProgressBarApi, ProgressScreen};
        use crate::tools::provider::{GITHUB_API_BASE_ENV, GITHUB_DOWNLOAD_BASE_ENV};
        use mediapm_conductor::NickelDocument;

        let tag = "cached-tag";
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/repos/yt-dlp/yt-dlp/releases/latest"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        for asset in ["yt-dlp.exe", "yt-dlp_macos", "yt-dlp_linux"] {
            Mock::given(method("GET"))
                .and(path(format!("/yt-dlp/yt-dlp/releases/download/{tag}/{asset}")))
                .respond_with(ResponseTemplate::new(200).set_body_bytes(b"stub binary".to_vec()))
                .mount(&server)
                .await;
        }

        let env_lock = lock_process_env();
        // SAFETY: the env lock the guard holds scopes these process-global
        // seams to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(GITHUB_API_BASE_ENV, server.uri());
            std::env::set_var(GITHUB_DOWNLOAD_BASE_ENV, server.uri());
        }

        let tmp = mediapm_utils::temp::cache_dir().expect("temp dir");
        let mut metadata_domain = CacheTtls::default().metadata_domain();
        // Zero TTL: the seeded entry is stale, and the loop-free cache never
        // prunes it away before the resolve reads it.
        metadata_domain.entry_ttl_seconds = 0;
        let cache = Cache::open_without_background(
            tmp.path(),
            &[metadata_domain, CacheTtls::default().content_domain()],
        )
        .await
        .expect("cache open");
        let api_url = format!(
            "{}/repos/yt-dlp/yt-dlp/releases/latest",
            crate::tools::provider::github_api_base()
        );
        cache
            .store_bytes(TOOL_METADATA_DOMAIN, &api_url, format!("{tag}\ncached-hash").as_bytes())
            .await;

        let (fetch, metadata) = crate::tools::provider::resolve_tool_fetch(
            "yt-dlp",
            &VersionSpec::Latest,
            Some((&cache, TOOL_METADATA_DOMAIN)),
            None,
        )
        .await
        .expect("the stale entry covers the failed request");
        assert_eq!(
            metadata.warnings.len(),
            1,
            "the resolve served stale metadata: {:?}",
            metadata.warnings
        );
        let expected_warning = metadata.warnings[0].clone();

        let cache = UserLevelCache::from_cache(cache);
        let cas = new_in_memory_cas();
        let screen = ProgressScreen::disabled();
        let outcome = PreResolveOutcome::Resolved(fetch, metadata);
        let payload = fetch_and_import_with_resolve_row(&cas, "yt-dlp", &cache, &screen, outcome)
            .await
            .expect("the stub payload provisions")
            .expect("yt-dlp yields a payload");

        unsafe {
            std::env::remove_var(GITHUB_API_BASE_ENV);
            std::env::remove_var(GITHUB_DOWNLOAD_BASE_ENV);
        }
        drop(env_lock);

        assert_eq!(
            payload.warnings,
            vec![expected_warning.clone()],
            "the metadata warning rides the payload's warning channel"
        );

        let bar: Arc<dyn ProgressBarApi> = Arc::new(screen.add_bar(0, "fetched"));
        let progress = OverallProgress::new(&bar);
        let entry = ProvisionEntry {
            tool_id: "yt-dlp".to_string(),
            tool_requirement: ToolRequirement::default(),
            kind: EntryKind::Explicit,
        };
        let mut generated_doc = NickelDocument::default();
        let mut report = ToolSyncReport::default();
        let mut live_state = std::collections::HashMap::new();
        apply_entry_outcome(
            &entry,
            EntryOutcome::Fetched { tool_id: "yt-dlp".to_string(), payload },
            &mut generated_doc,
            &ToolDeployments::empty(),
            &mut report,
            &mut live_state,
            0,
            &progress,
        );

        assert_eq!(
            report.warnings,
            vec![expected_warning],
            "the sync report carries exactly the stale-served warning"
        );
        cache.shutdown().await;
    }
}

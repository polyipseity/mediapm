//! MusicBrainz identity resolution ladder.
//!
//! The module owns the precedence and ambiguity policy described by the plan's
//! D10-D14 decisions. It accepts an injected fetch so tests can drive the ladder
//! with a fake and no live network. The tagger consumes the returned
//! [`Resolution`] instead of embedding precedence logic.

use std::collections::BTreeSet;
use std::fmt;

use anyhow::{Context, bail};
use async_trait::async_trait;
use musicbrainz_rs::entity::recording::Recording;
use musicbrainz_rs::entity::release::Release;
use musicbrainz_rs::entity::release_group::ReleaseGroup;

use crate::config::{Mbid, MediaIdentifiers, ReleaseChoice};

/// A warning or info diagnostic produced during resolution.
///
/// The tagger emits these through `tracing`; keeping them in the resolution
/// result makes the policy testable without a tracing subscriber.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ResolutionDiagnostic {
    /// A safe but non-obvious choice. The message names every non-chosen
    /// candidate so the choice is auditable.
    Info(String),
    /// A choice that could produce a wrong tag, or missing data the user should
    /// act on. The message names every non-chosen candidate where applicable.
    Warn(String),
}

impl ResolutionDiagnostic {
    /// Returns the human-readable message.
    #[must_use]
    pub(super) fn message(&self) -> &str {
        match self {
            Self::Info(message) | Self::Warn(message) => message,
        }
    }

    /// Returns `true` for warnings.
    #[must_use]
    pub(super) fn is_warn(&self) -> bool {
        matches!(self, Self::Warn(_))
    }
}

impl fmt::Display for ResolutionDiagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

/// Media facts available to resolution.
///
/// Track number, total track count, and duration come from the local file
/// (ffprobe/yt-dlp metadata or decoded audio). They are used by D13 track-slot
/// matching and D14 ambiguity disambiguation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct MediaFacts {
    /// File track number, when known.
    pub(super) track_number: Option<u32>,
    /// File disc number, when known.
    pub(super) disc_number: Option<u32>,
    /// Total tracks on the medium/file, when known.
    pub(super) track_count: Option<u32>,
    /// File duration in milliseconds, when known.
    pub(super) duration_ms: Option<u32>,
    /// Track title, when known.
    pub(super) title: Option<String>,
    /// Track artist, when known.
    pub(super) artist: Option<String>,
}

/// Resolved track slot within a release.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ResolvedTrack {
    /// MusicBrainz track identifier.
    pub(super) track_mbid: String,
    /// Recording identifier carried by the track, when present.
    pub(super) recording_mbid: Option<String>,
    /// Human-facing track number string from the release tracklist.
    pub(super) track_number: String,
    /// One-based disc position.
    pub(super) disc_number: u32,
    /// Optional total tracks on the disc.
    pub(super) total_tracks: Option<u32>,
    /// Optional total discs in the release.
    pub(super) total_discs: Option<u32>,
}

/// The resolved identity consumed by the tagger.
///
/// `release_group` is carried separately because it is used for genre and
/// deliberate cover-art decisions even when the release already embeds it.
#[derive(Debug, Clone)]
pub(super) struct Resolution {
    /// Resolved recording entity.
    pub(super) recording: Recording,
    /// Resolved release entity, when one could be determined.
    pub(super) release: Option<Release>,
    /// Resolved release group, when one could be determined.
    pub(super) release_group: Option<ReleaseGroup>,
    /// Resolved track slot within the release, when one could be determined.
    pub(super) track: Option<ResolvedTrack>,
    /// Diagnostics that must be reported. Warnings name candidates that could
    /// produce wrong tags; infos name safe but non-obvious choices.
    pub(super) diagnostics: Vec<ResolutionDiagnostic>,
}

/// AcoustID lookup result used by resolution.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct AcoustIdHint {
    /// Recording MBID suggested by AcoustID.
    pub(super) recording_mbid: Option<String>,
    /// Release MBID suggested by AcoustID.
    pub(super) release_mbid: Option<String>,
}

/// Injected fetch boundary for resolution.
///
/// Production implements this over the real MusicBrainz/AcoustID clients.
/// Tests implement it with canned responses and no network.
#[async_trait]
pub(super) trait ResolutionFetch: Send + Sync {
    /// Fetches a recording entity, including releases sufficient for D12.
    async fn fetch_recording(&self, mbid: &str) -> anyhow::Result<Recording>;

    /// Fetches a release entity, including media/tracks and release group.
    async fn fetch_release(&self, mbid: &str) -> anyhow::Result<Release>;

    /// Fetches a release group entity.
    async fn fetch_release_group(&self, mbid: &str) -> anyhow::Result<ReleaseGroup>;

    /// Looks up releases by MusicBrainz disc ID.
    async fn lookup_discid(&self, discid: &str) -> anyhow::Result<Vec<Release>>;

    /// Looks up recordings by ISRC.
    async fn lookup_isrc(&self, isrc: &str) -> anyhow::Result<Vec<Recording>>;

    /// Looks up recordings by ISWC (work -> recordings).
    async fn lookup_iswc(&self, iswc: &str) -> anyhow::Result<Vec<Recording>>;

    /// Performs AcoustID lookup when identity mode allows it.
    async fn lookup_acoustid(&self) -> anyhow::Result<AcoustIdHint>;
}

/// Identifiers contributed by a specific ladder level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum LadderLevel {
    Track = 1,
    Recording = 2,
    Release = 3,
    ReleaseGroup = 4,
    DiscId = 5,
    Isrc = 6,
    Iswc = 7,
    AcoustId = 8,
}

impl LadderLevel {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Track => "musicbrainz_track_id",
            Self::Recording => "musicbrainz_recording_id",
            Self::Release => "musicbrainz_release_id",
            Self::ReleaseGroup => "musicbrainz_release_group_id",
            Self::DiscId => "discid",
            Self::Isrc => "isrc",
            Self::Iswc => "iswc",
            Self::AcoustId => "acoustid",
        }
    }
}

/// Resolves MusicBrainz identity according to the per-identifier intent model.
///
/// # Errors
///
/// Returns an error when inputs are contradictory, when a required fetch
/// fails, or when resolution cannot produce a recording.
pub(super) async fn resolve_identity(
    identifiers: &MediaIdentifiers,
    media_facts: &MediaFacts,
    fetch: &dyn ResolutionFetch,
) -> anyhow::Result<Resolution> {
    identifiers.validate_required_producible().map_err(anyhow::Error::msg)?;

    if identifiers_all_none(identifiers) {
        bail!("all identifiers are set to 'none'; MusicBrainz resolution is disabled");
    }

    let mut diagnostics = Vec::new();
    let mut state = ResolutionState::default();

    // Seed explicit values first; they are authoritative and never inferred.
    apply_explicit_identifiers(identifiers, &mut state);

    // Non-AcoustID rungs: run for explicit lookup keys. These may fill
    // recording/release/release_group and make AcoustID unnecessary.
    apply_discid(identifiers, media_facts, fetch, &mut state, &mut diagnostics).await?;
    apply_isrc(identifiers, media_facts, fetch, &mut state, &mut diagnostics).await?;
    apply_iswc(identifiers, media_facts, fetch, &mut state, &mut diagnostics).await?;

    // D14: AcoustID runs only when at least one Required field remains
    // unresolved after every non-AcoustID rung. Infer never calls AcoustID.
    if acoustid_needed(identifiers, &state) {
        apply_acoustid(identifiers, fetch, &mut state).await?;
    }

    // Fail early for Required fields AcoustID could have resolved but didn't.
    // This keeps "required" from silently degrading to "infer".
    fail_unresolved_required_after_acoustid(identifiers, &state)?;

    hydrate_recording(fetch, &mut state).await?;
    hydrate_release(identifiers, media_facts, fetch, &mut state, &mut diagnostics).await?;
    hydrate_release_group(fetch, &mut state).await?;
    resolve_track_slot(identifiers, media_facts, &mut state, &mut diagnostics);

    fail_unresolved_required_after_hydration(identifiers, &state)?;

    let recording = state.recording.clone().context("resolution completed without a recording")?;
    let release = state.release.clone();
    let release_group = state
        .release_group
        .clone()
        .or_else(|| release.as_ref().and_then(|r| r.release_group.clone()));

    Ok(Resolution { recording, release, release_group, track: state.track.clone(), diagnostics })
}

fn identifiers_all_none(identifiers: &MediaIdentifiers) -> bool {
    identifiers.musicbrainz_recording_id_effective().is_none()
        && identifiers.musicbrainz_release_id_effective().is_none()
        && identifiers.musicbrainz_release_group_id_effective().is_none()
        && identifiers.musicbrainz_track_id_effective().is_none()
        && identifiers.isrc_effective().is_none()
        && identifiers.discid_effective().is_none()
        && identifiers.iswc_effective().is_none()
}

#[derive(Debug, Default)]
struct ResolutionState {
    recording_mbid: Option<FieldSource>,
    release_mbid: Option<FieldSource>,
    release_group_mbid: Option<FieldSource>,
    track_mbid: Option<FieldSource>,
    recording: Option<Recording>,
    release: Option<Release>,
    release_group: Option<ReleaseGroup>,
    track: Option<ResolvedTrack>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FieldSource {
    value: String,
    level: LadderLevel,
}

impl FieldSource {
    fn new(value: String, level: LadderLevel) -> Self {
        Self { value, level }
    }
}

fn set_field(
    slot: &mut Option<FieldSource>,
    value: String,
    level: LadderLevel,
    field_name: &str,
) -> anyhow::Result<()> {
    if let Some(existing) = slot.as_ref() {
        if existing.value == value {
            return Ok(());
        }
        bail!(
            "conflicting {field_name}: '{}' from {} disagrees with '{}' from {}",
            existing.value,
            existing.level.as_str(),
            value,
            level.as_str(),
        );
    }
    *slot = Some(FieldSource::new(value, level));
    Ok(())
}

fn apply_explicit_identifiers(identifiers: &MediaIdentifiers, state: &mut ResolutionState) {
    if let Some(mbid) = identifiers.musicbrainz_track_id.as_stated().and_then(|v| v.as_explicit()) {
        state.track_mbid = Some(FieldSource::new(mbid.as_str().to_string(), LadderLevel::Track));
    }
    if let Some(mbid) =
        identifiers.musicbrainz_recording_id.as_stated().and_then(|v| v.as_explicit())
    {
        state.recording_mbid =
            Some(FieldSource::new(mbid.as_str().to_string(), LadderLevel::Recording));
    }
    if let Some(mbid) = identifiers.musicbrainz_release_id.as_stated().and_then(|v| v.as_explicit())
    {
        state.release_mbid =
            Some(FieldSource::new(mbid.as_str().to_string(), LadderLevel::Release));
    }
    if let Some(mbid) =
        identifiers.musicbrainz_release_group_id.as_stated().and_then(|v| v.as_explicit())
    {
        state.release_group_mbid =
            Some(FieldSource::new(mbid.as_str().to_string(), LadderLevel::ReleaseGroup));
    }
}

/// Returns true when AcoustID should run (D14): at least one Required field
/// remains unresolved after non-AcoustID rungs. Infer/Never do not trigger it.
fn acoustid_needed(identifiers: &MediaIdentifiers, state: &ResolutionState) -> bool {
    (identifiers.musicbrainz_recording_id_effective().is_required()
        && state.recording_mbid.is_none())
        || (identifiers.musicbrainz_release_id_effective().is_required()
            && state.release_mbid.is_none())
        || (identifiers.musicbrainz_release_group_id_effective().is_required()
            && state.release_group_mbid.is_none())
        || (identifiers.musicbrainz_track_id_effective().is_required()
            && state.track_mbid.is_none())
}

async fn apply_acoustid(
    identifiers: &MediaIdentifiers,
    fetch: &dyn ResolutionFetch,
    state: &mut ResolutionState,
) -> anyhow::Result<()> {
    let hint = fetch.lookup_acoustid().await?;
    // Deliberate precedence rule: a resolved value wins over an AcoustID hint
    // even though `LadderLevel` ranks AcoustId highest, and explicit intent
    // always wins. AcoustID only fills fields that are still unresolved, so a
    // disagreeing hint is dropped instead of raised as a conflict.
    if !identifiers.musicbrainz_recording_id_effective().is_none()
        && state.recording_mbid.is_none()
        && let Some(recording_mbid) = hint.recording_mbid
    {
        set_field(&mut state.recording_mbid, recording_mbid, LadderLevel::AcoustId, "recording")?;
    }
    if !identifiers.musicbrainz_release_id_effective().is_none()
        && state.release_mbid.is_none()
        && let Some(release_mbid) = hint.release_mbid
    {
        set_field(&mut state.release_mbid, release_mbid, LadderLevel::AcoustId, "release")?;
    }
    Ok(())
}

fn fail_unresolved_required_after_acoustid(
    identifiers: &MediaIdentifiers,
    state: &ResolutionState,
) -> anyhow::Result<()> {
    // D14: any Required field still unresolved after AcoustID is a hard error
    // naming that field. AcoustID can only fill recording/release, so
    // release_group/track can only be satisfied by explicit values or by
    // release/recording hydration that already happened? No - hydration happens
    // after this check; but release_group/track may be resolvable from
    // already-known release/recording MBIDs. Only fail here when the MBID is
    // still unknown and no later rung can produce it.
    if identifiers.musicbrainz_release_group_id_effective().is_required()
        && state.release_group_mbid.is_none()
    {
        // release_group can be derived during hydration if release becomes known.
        // Defer only if release is already known or will be fetched.
        let release_known = state.release_mbid.is_some() || state.release.is_some();
        if !release_known {
            bail!(
                "required identifier 'musicbrainz_release_group_id' could not be resolved after AcoustID"
            );
        }
    }
    if identifiers.musicbrainz_track_id_effective().is_required() && state.track_mbid.is_none() {
        // track can be derived from release+recording during slot resolution.
        let resolvable_later = state.release_mbid.is_some()
            || state.release.is_some()
            || (state.recording_mbid.is_some() && state.release_mbid.is_some());
        if !resolvable_later {
            bail!(
                "required identifier 'musicbrainz_track_id' could not be resolved after AcoustID"
            );
        }
    }
    // recording/release also must be named if still missing after acoustid.
    if identifiers.musicbrainz_recording_id_effective().is_required()
        && state.recording_mbid.is_none()
    {
        bail!(
            "required identifier 'musicbrainz_recording_id' could not be resolved after AcoustID"
        );
    }
    if identifiers.musicbrainz_release_id_effective().is_required() && state.release_mbid.is_none()
    {
        bail!("required identifier 'musicbrainz_release_id' could not be resolved after AcoustID");
    }
    Ok(())
}

fn fail_unresolved_required_after_hydration(
    identifiers: &MediaIdentifiers,
    state: &ResolutionState,
) -> anyhow::Result<()> {
    if identifiers.musicbrainz_release_group_id_effective().is_required()
        && state.release_group.is_none()
        && state.release_group_mbid.is_none()
    {
        bail!("required identifier 'musicbrainz_release_group_id' could not be resolved");
    }
    if identifiers.musicbrainz_track_id_effective().is_required() && state.track.is_none() {
        bail!("required identifier 'musicbrainz_track_id' could not be resolved");
    }
    if identifiers.musicbrainz_release_id_effective().is_required()
        && state.release.is_none()
        && state.release_mbid.is_none()
    {
        bail!("required identifier 'musicbrainz_release_id' could not be resolved");
    }
    Ok(())
}

async fn apply_discid(
    identifiers: &MediaIdentifiers,
    media_facts: &MediaFacts,
    fetch: &dyn ResolutionFetch,
    state: &mut ResolutionState,
    diagnostics: &mut Vec<ResolutionDiagnostic>,
) -> anyhow::Result<()> {
    let Some(discid) = identifiers.discid.as_stated().and_then(|v| v.as_explicit()) else {
        return Ok(());
    };
    let releases = fetch
        .lookup_discid(discid.as_str())
        .await
        .with_context(|| format!("looking up discid '{}'", discid.as_str()))?;
    let release = select_discid_release(&releases, media_facts, discid.as_str(), diagnostics)?;
    if !identifiers.musicbrainz_release_id_effective().is_none() {
        set_field(&mut state.release_mbid, release.id.clone(), LadderLevel::DiscId, "release")?;
    }
    if !identifiers.musicbrainz_release_group_id_effective().is_none()
        && let Some(rg) = release.release_group.as_ref()
    {
        set_field(
            &mut state.release_group_mbid,
            rg.id.clone(),
            LadderLevel::DiscId,
            "release_group",
        )?;
    }
    if !identifiers.musicbrainz_recording_id_effective().is_none()
        && state.recording_mbid.is_none()
        && let Some(recording_mbid) = infer_recording_mbid_from_release(
            &release,
            media_facts,
            diagnostics,
            "discid",
            discid.as_str(),
        )
    {
        set_field(&mut state.recording_mbid, recording_mbid, LadderLevel::DiscId, "recording")?;
    }
    state.release = Some(release);
    Ok(())
}

fn infer_recording_mbid_from_release(
    release: &Release,
    media_facts: &MediaFacts,
    diagnostics: &mut Vec<ResolutionDiagnostic>,
    source: &str,
    source_id: &str,
) -> Option<String> {
    let candidates = release_recording_candidates(release);
    if candidates.is_empty() {
        return None;
    }
    if candidates.len() == 1 {
        return Some(candidates[0].clone());
    }

    if let Some(track_number) = media_facts.track_number {
        let disc = media_facts.disc_number.unwrap_or(1);
        let matched = candidates_matching_track_number(release, track_number, disc);
        if matched.len() == 1 {
            report_ambiguity(
                diagnostics,
                &format!("{source} '{source_id}' resolved a release with multiple recordings"),
                &matched[0],
                candidates.iter().map(String::as_str),
                "by file track number",
            );
            return Some(matched[0].clone());
        }
    }

    if let Some(duration_ms) = media_facts.duration_ms {
        let matched = candidates_matching_duration(release, duration_ms);
        if matched.len() == 1 {
            report_ambiguity(
                diagnostics,
                &format!("{source} '{source_id}' resolved a release with multiple recordings"),
                &matched[0],
                candidates.iter().map(String::as_str),
                "by media duration",
            );
            return Some(matched[0].clone());
        }
    }

    diagnostics.push(ResolutionDiagnostic::Warn(format!(
        "{source} '{source_id}' resolved release '{}' with {} recordings; cannot determine recording without media hints",
        release.id,
        candidates.len()
    )));
    None
}

fn release_recording_candidates(release: &Release) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut candidates = Vec::new();
    for medium in release.media.as_ref().into_iter().flatten() {
        for track in medium.tracks.as_ref().into_iter().flatten() {
            let Some(recording) = track.recording.as_ref() else { continue };
            if seen.insert(recording.id.clone()) {
                candidates.push(recording.id.clone());
            }
        }
    }
    candidates
}

fn candidates_matching_track_number(
    release: &Release,
    track_number: u32,
    disc: u32,
) -> Vec<String> {
    let mut out = Vec::new();
    for medium in release.media.as_ref().into_iter().flatten() {
        if medium.position.unwrap_or(1) != disc {
            continue;
        }
        for track in medium.tracks.as_ref().into_iter().flatten() {
            if track_number_matches(&track.number, track_number)
                && let Some(recording) = track.recording.as_ref()
                && !out.iter().any(|id| id == &recording.id)
            {
                out.push(recording.id.clone());
            }
        }
    }
    out
}

fn candidates_matching_duration(release: &Release, duration_ms: u32) -> Vec<String> {
    let mut out = Vec::new();
    let tolerance = 10_000_u32.max(duration_ms / 10);
    for medium in release.media.as_ref().into_iter().flatten() {
        for track in medium.tracks.as_ref().into_iter().flatten() {
            let Some(length) = track.length else { continue };
            if length.abs_diff(duration_ms) <= tolerance
                && let Some(recording) = track.recording.as_ref()
                && !out.iter().any(|id| id == &recording.id)
            {
                out.push(recording.id.clone());
            }
        }
    }
    out
}

async fn apply_isrc(
    identifiers: &MediaIdentifiers,
    _media_facts: &MediaFacts,
    fetch: &dyn ResolutionFetch,
    state: &mut ResolutionState,
    diagnostics: &mut Vec<ResolutionDiagnostic>,
) -> anyhow::Result<()> {
    let Some(isrc) = identifiers.isrc.as_stated().and_then(|v| v.as_explicit()) else {
        return Ok(());
    };
    let recordings = fetch
        .lookup_isrc(isrc.as_str())
        .await
        .with_context(|| format!("looking up isrc '{}'", isrc.as_str()))?;
    let recording = select_recording_candidate(
        &recordings,
        state.release_mbid.as_ref(),
        diagnostics,
        "isrc",
        isrc.as_str(),
    )?;
    if !identifiers.musicbrainz_recording_id_effective().is_none() {
        set_field(&mut state.recording_mbid, recording.id.clone(), LadderLevel::Isrc, "recording")?;
    }
    // Do not store the lookup candidate directly: ISRC lookup responses can be
    // sparse and omit `releases`, which D12 release inference needs. Keep the
    // MBID and let `hydrate_recording` fetch the full recording entity.
    Ok(())
}

async fn apply_iswc(
    identifiers: &MediaIdentifiers,
    _media_facts: &MediaFacts,
    fetch: &dyn ResolutionFetch,
    state: &mut ResolutionState,
    diagnostics: &mut Vec<ResolutionDiagnostic>,
) -> anyhow::Result<()> {
    let Some(iswc) = identifiers.iswc.as_stated().and_then(|v| v.as_explicit()) else {
        return Ok(());
    };
    let recordings = fetch
        .lookup_iswc(iswc.as_str())
        .await
        .with_context(|| format!("looking up iswc '{}'", iswc.as_str()))?;
    let recording = select_recording_candidate(
        &recordings,
        state.release_mbid.as_ref(),
        diagnostics,
        "iswc",
        iswc.as_str(),
    )?;
    if !identifiers.musicbrainz_recording_id_effective().is_none() {
        set_field(&mut state.recording_mbid, recording.id.clone(), LadderLevel::Iswc, "recording")?;
    }
    // Do not store the lookup candidate directly: ISWC lookup responses can be
    // sparse and omit `releases`, which D12 release inference needs. Keep the
    // MBID and let `hydrate_recording` fetch the full recording entity.
    Ok(())
}

fn select_recording_candidate(
    recordings: &[Recording],
    release_hint: Option<&FieldSource>,
    diagnostics: &mut Vec<ResolutionDiagnostic>,
    source: &str,
    source_id: &str,
) -> anyhow::Result<Recording> {
    if recordings.is_empty() {
        bail!("{source} '{source_id}' did not resolve to any recording");
    }
    if recordings.len() == 1 {
        return Ok(recordings[0].clone());
    }

    if let Some(release_hint) = release_hint {
        let mut matching = recordings
            .iter()
            .filter(|recording| recording_in_release(recording, &release_hint.value))
            .cloned()
            .collect::<Vec<_>>();
        if matching.len() == 1 {
            let chosen = matching.remove(0);
            let reason =
                format!("as the only recording matching hinted release '{}'", release_hint.value);
            report_ambiguity(
                diagnostics,
                &format!("{source} '{source_id}' resolved to multiple recordings"),
                &chosen.id,
                recordings.iter().map(|r| r.id.as_str()),
                &reason,
            );
            return Ok(chosen);
        }
        if matching.len() > 1 {
            let chosen = choose_deterministic_recording(&matching);
            report_ambiguity(
                diagnostics,
                &format!(
                    "{source} '{source_id}' resolved to multiple recordings on hinted release '{}'",
                    release_hint.value
                ),
                &chosen.id,
                matching.iter().map(|r| r.id.as_str()),
                "deterministically (lowest MBID among hinted-release matches)",
            );
            return Ok(chosen);
        }
    }

    let chosen = choose_deterministic_recording(recordings);
    report_ambiguity(
        diagnostics,
        &format!("{source} '{source_id}' resolved to multiple recordings"),
        &chosen.id,
        recordings.iter().map(|r| r.id.as_str()),
        "deterministically (lowest MBID)",
    );
    Ok(chosen)
}

fn choose_deterministic_recording(recordings: &[Recording]) -> Recording {
    let mut sorted = recordings.to_vec();
    sorted.sort_by(|a, b| a.id.cmp(&b.id));
    sorted.remove(0)
}

fn recording_in_release(recording: &Recording, release_mbid: &str) -> bool {
    recording
        .releases
        .as_ref()
        .is_some_and(|releases| releases.iter().any(|release| release.id == release_mbid))
}

fn report_ambiguity<'a>(
    diagnostics: &mut Vec<ResolutionDiagnostic>,
    context: &str,
    chosen_id: &str,
    candidates: impl Iterator<Item = &'a str>,
    chosen_reason: &str,
) {
    let mut non_chosen =
        candidates.filter(|id| *id != chosen_id).map(ToOwned::to_owned).collect::<BTreeSet<_>>();
    non_chosen.remove(chosen_id);
    if non_chosen.is_empty() {
        return;
    }
    let names = non_chosen.into_iter().collect::<Vec<_>>().join(", ");
    diagnostics.push(ResolutionDiagnostic::Warn(format!(
        "{context}; chose '{chosen_id}' {chosen_reason}; non-chosen candidates: {names}"
    )));
}

async fn hydrate_recording(
    fetch: &dyn ResolutionFetch,
    state: &mut ResolutionState,
) -> anyhow::Result<()> {
    if let Some(recording) = state.recording.as_ref() {
        if state.recording_mbid.is_none() {
            state.recording_mbid =
                Some(FieldSource::new(recording.id.clone(), LadderLevel::Recording));
        }
        // Lookup candidates (ISRC/ISWC, and future lookup providers) can be
        // sparse. D12 release inference needs `recording.releases`; when the
        // hydrated recording lacks them, fetch the full recording entity.
        if recording.releases.as_ref().is_some_and(|releases| !releases.is_empty()) {
            return Ok(());
        }
    }

    let Some(recording_mbid) = state.recording_mbid.as_ref() else {
        bail!("could not resolve a MusicBrainz recording from the supplied identifiers/mode");
    };
    let recording = fetch
        .fetch_recording(&recording_mbid.value)
        .await
        .with_context(|| format!("fetching MusicBrainz recording '{}'", recording_mbid.value))?;
    state.recording = Some(recording);
    Ok(())
}

async fn hydrate_release(
    identifiers: &MediaIdentifiers,
    media_facts: &MediaFacts,
    fetch: &dyn ResolutionFetch,
    state: &mut ResolutionState,
    diagnostics: &mut Vec<ResolutionDiagnostic>,
) -> anyhow::Result<()> {
    let recording = state
        .recording
        .as_ref()
        .context("recording must be hydrated before release selection")?
        .clone();

    if identifiers.musicbrainz_release_id_effective().is_none() {
        return Ok(());
    }

    if let Some(release_mbid) = state.release_mbid.as_ref().map(|s| s.value.clone()) {
        let release = fetch_release_checked(fetch, &release_mbid, &recording.id).await?;
        let hinted = hinted_release_mbid(identifiers, state);
        let is_hint = hinted.as_deref() == Some(release_mbid.as_str())
            && !matches!(
                state.release_mbid.as_ref().map(|s| s.level),
                Some(LadderLevel::Recording | LadderLevel::Release)
            );
        if let Some(releases) = recording.releases.as_ref().filter(|r| !r.is_empty())
            && (is_hint || hinted.as_deref() == Some(release_mbid.as_str()))
        {
            report_release_non_chosen(
                diagnostics,
                "release hint selected a release hinted by another identifier",
                &release_mbid,
                releases,
            );
        }
        if state.release_group_mbid.is_none()
            && let Some(rg) = release.release_group.as_ref()
        {
            state.release_group_mbid = Some(FieldSource::new(
                rg.id.clone(),
                state.release_mbid.as_ref().map_or(LadderLevel::Release, |s| s.level),
            ));
        }
        state.release = Some(release);
        return Ok(());
    }

    let Some(releases) = recording.releases.as_ref().filter(|r| !r.is_empty()) else {
        return Ok(());
    };

    let hinted_release = hinted_release_mbid(identifiers, state);
    let choice = if let Some(hinted) = hinted_release.as_deref() {
        match Mbid::parse(hinted) {
            Ok(mbid) if releases.iter().any(|r| r.id == mbid.as_str()) => {
                ReleaseChoice::Explicit(mbid)
            }
            _ => ReleaseChoice::Infer,
        }
    } else {
        ReleaseChoice::Infer
    };
    let selection = select_release(releases, media_facts, &choice);
    report_release_selection(diagnostics, &recording.id, &selection);

    let Some(chosen) = selection.chosen else {
        return Ok(());
    };

    let release = fetch_release_checked(fetch, &chosen.id, &recording.id).await?;
    state.release_mbid = Some(FieldSource::new(
        release.id.clone(),
        hinted_release.as_ref().map_or(LadderLevel::Recording, |_| LadderLevel::Recording),
    ));
    if let Some(rg) = release.release_group.as_ref() {
        state.release_group_mbid = Some(FieldSource::new(rg.id.clone(), LadderLevel::ReleaseGroup));
    }
    state.release = Some(release);
    Ok(())
}

fn hinted_release_mbid(identifiers: &MediaIdentifiers, state: &ResolutionState) -> Option<String> {
    if identifiers.explicit_musicbrainz_release_id().is_some() {
        return state.release_mbid.as_ref().map(|s| s.value.clone());
    }
    state
        .release_mbid
        .as_ref()
        .filter(|s| matches!(s.level, LadderLevel::AcoustId | LadderLevel::DiscId))
        .map(|s| s.value.clone())
}

async fn fetch_release_checked(
    fetch: &dyn ResolutionFetch,
    release_mbid: &str,
    recording_mbid: &str,
) -> anyhow::Result<Release> {
    let release = fetch
        .fetch_release(release_mbid)
        .await
        .with_context(|| format!("fetching MusicBrainz release '{release_mbid}'"))?;
    if !release_contains_recording(&release, recording_mbid) {
        bail!(
            "release '{release_mbid}' does not contain recording '{recording_mbid}'; identifiers are contradictory"
        );
    }
    Ok(release)
}

fn release_contains_recording(release: &Release, recording_mbid: &str) -> bool {
    release.media.as_ref().is_some_and(|media| {
        media.iter().any(|medium| {
            medium.tracks.as_ref().is_some_and(|tracks| {
                tracks.iter().any(|track| {
                    track.recording.as_ref().is_some_and(|recording| recording.id == recording_mbid)
                })
            })
        })
    })
}

/// Outcome of release selection.
pub(super) struct ReleaseSelection<'a> {
    /// The chosen release, or `None` when no candidate is acceptable.
    pub(super) chosen: Option<&'a Release>,
    /// Human-readable reason for the decision.
    pub(super) reason: String,
    /// Rejected candidates with per-candidate reasons.
    pub(super) rejected: Vec<(&'a Release, String)>,
}

/// Minimum similarity required for an auto-selected release to be accepted.
const RELEASE_MIN_SIMILARITY: f64 = 0.45;
/// Minimum margin between best and runner-up for a confident auto selection.
/// Default 0.0 means no margin required; set > 0.0 to reject close ties.
const RELEASE_MIN_MARGIN: f64 = 0.0;

/// Selects a release according to `choice`.
///
/// For `Auto`, scores candidates by Picard-style weighted similarity and
/// accepts the best candidate only when it is above `min_similarity` and ahead
/// of the runner-up by `min_margin`. Every non-chosen candidate is reported.
pub(super) fn select_release<'a>(
    candidates: &'a [Release],
    facts: &MediaFacts,
    choice: &ReleaseChoice,
) -> ReleaseSelection<'a> {
    match choice {
        ReleaseChoice::None => ReleaseSelection {
            chosen: Option::None,
            reason: "release selection disabled by musicbrainz_release_id=none".to_string(),
            rejected: candidates
                .iter()
                .map(|r| (r, "release selection disabled".to_string()))
                .collect(),
        },
        ReleaseChoice::Explicit(mbid) => {
            if let Some(chosen) = candidates.iter().find(|r| r.id == mbid.as_str()) {
                let rejected = candidates
                    .iter()
                    .filter(|r| r.id != chosen.id)
                    .map(|r| (r, "explicit release id selected a different release".to_string()))
                    .collect();
                ReleaseSelection {
                    chosen: Some(chosen),
                    reason: format!("explicit musicbrainz_release_id '{}'", mbid.as_str()),
                    rejected,
                }
            } else {
                ReleaseSelection {
                    chosen: Option::None,
                    reason: format!(
                        "explicit musicbrainz_release_id '{}' was not among recording release candidates",
                        mbid.as_str()
                    ),
                    rejected: candidates
                        .iter()
                        .map(|r| (r, "explicit release id not present in candidates".to_string()))
                        .collect(),
                }
            }
        }
        ReleaseChoice::Infer | ReleaseChoice::Required => select_release_auto(candidates, facts),
    }
}

#[derive(Clone, Copy)]
struct ReleaseScore {
    total: f64,
    track_count: f64,
    duration: f64,
    title: f64,
    artist: f64,
    preference: f64,
}

fn select_release_auto<'a>(candidates: &'a [Release], facts: &MediaFacts) -> ReleaseSelection<'a> {
    let mut scored: Vec<(&'a Release, ReleaseScore)> =
        candidates.iter().map(|release| (release, score_release(release, facts))).collect();
    scored.sort_by(|(a, sa), (b, sb)| {
        sb.total
            .partial_cmp(&sa.total)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| release_preference_rank(b).cmp(&release_preference_rank(a)))
            .then_with(|| better_date_rank(b).cmp(&better_date_rank(a)))
            .then_with(|| a.id.cmp(&b.id))
    });

    let Some((best, best_score)) = scored.first().copied() else {
        return ReleaseSelection {
            chosen: Option::None,
            reason: "no release candidates were available for auto selection".to_string(),
            rejected: Vec::new(),
        };
    };

    let runner_up = scored.get(1).copied();
    let margin = runner_up.map_or(best_score.total, |(_, s)| best_score.total - s.total);

    if best_score.total < RELEASE_MIN_SIMILARITY {
        return ReleaseSelection {
            chosen: Option::None,
            reason: format!(
                "auto release selection rejected all candidates below min_similarity {:.3} (best '{}' scored {:.3})",
                RELEASE_MIN_SIMILARITY, best.id, best_score.total
            ),
            rejected: scored
                .iter()
                .map(|(r, s)| (*r, format_release_score_reason(*s, best_score.total)))
                .collect(),
        };
    }

    if let Some((second, second_score)) = runner_up
        && margin < RELEASE_MIN_MARGIN
    {
        return ReleaseSelection {
            chosen: Option::None,
            reason: format!(
                "auto release selection ambiguous: best '{}' scored {:.3}, runner-up '{}' scored {:.3}, margin {:.3} below min_margin {:.3}",
                best.id,
                best_score.total,
                second.id,
                second_score.total,
                margin,
                RELEASE_MIN_MARGIN
            ),
            rejected: scored
                .iter()
                .map(|(r, s)| (*r, format_release_score_reason(*s, best_score.total)))
                .collect(),
        };
    }

    let rejected = scored
        .iter()
        .skip(1)
        .map(|(r, s)| (*r, format_release_rejection_reason(*s, best_score.total, margin)))
        .collect();
    ReleaseSelection {
        chosen: Some(best),
        reason: format!(
            "auto release selection chose '{}' with score {:.3} (margin {:.3} over runner-up)",
            best.id, best_score.total, margin
        ),
        rejected,
    }
}

fn score_release(release: &Release, facts: &MediaFacts) -> ReleaseScore {
    let track_count = score_track_count(release, facts);
    let duration = score_duration(release, facts);
    let title = score_title(release, facts);
    let artist = score_artist(release, facts);
    let preference = score_release_preference(release);

    // Weighted similarity: track count and duration are strong signals for
    // release selection; title/artist help when metadata is available; release
    // preference breaks otherwise-close ties (official/full-date/country/type).
    let total = (track_count * 0.30)
        + (duration * 0.30)
        + (title * 0.15)
        + (artist * 0.15)
        + (preference * 0.10);
    ReleaseScore { total, track_count, duration, title, artist, preference }
}

fn score_track_count(release: &Release, facts: &MediaFacts) -> f64 {
    let Some(expected) = facts.track_count else {
        return 0.5;
    };
    let Some(media) = release.media.as_ref() else {
        return 0.0;
    };
    let mut best: f64 = 0.0;
    for medium in media {
        let actual = medium.track_count;
        if actual == expected {
            return 1.0;
        }
        let diff = f64::from(actual.abs_diff(expected));
        let denom = f64::from(expected.max(actual).max(1));
        let score = (1.0 - (diff / denom)).max(0.0);
        if score > best {
            best = score;
        }
    }
    // Also consider total track count across release.
    let total: u32 = media.iter().map(|m| m.track_count).sum();
    if total == expected {
        return 1.0;
    }
    let diff = f64::from(total.abs_diff(expected));
    let denom = f64::from(expected.max(total).max(1));
    best.max((1.0 - (diff / denom)).max(0.0))
}

fn score_duration(release: &Release, facts: &MediaFacts) -> f64 {
    let Some(expected) = facts.duration_ms else {
        return 0.5;
    };
    let Some(actual) = release_total_duration_ms(release) else {
        return 0.5;
    };
    let diff = f64::from(actual.abs_diff(expected));
    let tol = (f64::from(expected) * 0.10).max(10_000.0);
    if diff <= tol {
        1.0 - (diff / (tol * 2.0))
    } else {
        let denom = f64::from(expected.max(actual).max(1));
        (1.0 - (diff / denom)).max(0.0) * 0.5
    }
}

fn score_title(release: &Release, facts: &MediaFacts) -> f64 {
    let Some(expected_title) = facts_title(facts) else {
        return 0.5;
    };
    let candidate = release.title.to_lowercase();
    normalized_string_similarity(&expected_title, &candidate)
}

fn score_artist(release: &Release, facts: &MediaFacts) -> f64 {
    let Some(expected_artist) = facts_artist(facts) else {
        return 0.5;
    };
    let candidate = release
        .artist_credit
        .as_ref()
        .map(|ac| ac.iter().map(|c| c.name.as_str()).collect::<Vec<_>>().join("").to_lowercase())
        .unwrap_or_default();
    if candidate.is_empty() {
        return 0.5;
    }
    normalized_string_similarity(&expected_artist, &candidate)
}

fn facts_title(facts: &MediaFacts) -> Option<String> {
    facts.title.as_deref().map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty())
}

fn facts_artist(facts: &MediaFacts) -> Option<String> {
    facts.artist.as_deref().map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty())
}

fn score_release_preference(release: &Release) -> f64 {
    let mut score: f64 = 0.0;
    if matches!(
        release.status.as_ref(),
        Some(musicbrainz_rs::entity::release::ReleaseStatus::Official)
    ) {
        score += 0.35;
    }
    if release_date_precision(release) >= 3 {
        score += 0.25;
    } else if release_date_precision(release) == 2 {
        score += 0.15;
    } else if release_date_precision(release) == 1 {
        score += 0.05;
    }
    if matches!(release.country.as_deref(), Some("XW" | "XE" | "US" | "GB")) {
        score += 0.10;
    }
    if is_compilation_like(release) {
        score -= 0.20;
    }
    score.clamp(0.0, 1.0)
}

fn release_preference_rank(release: &Release) -> i32 {
    let mut rank: i32 = 0;
    if matches!(
        release.status.as_ref(),
        Some(musicbrainz_rs::entity::release::ReleaseStatus::Official)
    ) {
        rank += 100;
    }
    rank += i32::from(release_date_precision(release)) * 10;
    if matches!(release.country.as_deref(), Some("XW" | "XE" | "US" | "GB")) {
        rank += 5;
    }
    if is_compilation_like(release) {
        rank -= 20;
    }
    rank
}

fn is_compilation_like(release: &Release) -> bool {
    release.release_group.as_ref().is_some_and(|rg| {
        rg.secondary_types.iter().any(|t| {
            let name = format!("{t:?}").to_lowercase();
            name.contains("compilation")
        })
    })
}

fn release_date_precision(release: &Release) -> u8 {
    let Some(date) = release.date.as_ref().map(|d| d.0.trim()).filter(|d| !d.is_empty()) else {
        return 0;
    };
    let parts = date.split('-').count();
    match parts {
        3 => 3,
        2 => 2,
        1 => 1,
        _ => 0,
    }
}

fn better_date_rank(release: &Release) -> u8 {
    release_date_precision(release)
}

/// Returns `true` when `left` is a better (more precise/usable) date than `right`.
#[cfg(test)]
pub(super) fn better_date(left: &str, right: &str) -> bool {
    date_precision(left) > date_precision(right)
}

#[cfg(test)]
fn date_precision(date: &str) -> u8 {
    let trimmed = date.trim();
    if trimmed.is_empty() {
        return 0;
    }
    match trimmed.split('-').count() {
        3 => 3,
        2 => 2,
        1 if trimmed.chars().all(|c| c.is_ascii_digit()) => 1,
        _ => 0,
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "title lengths are small; f64 mantissa is sufficient for similarity scoring"
)]
fn normalized_string_similarity(a: &str, b: &str) -> f64 {
    if a == b {
        return 1.0;
    }
    if a.is_empty() || b.is_empty() {
        return 0.0;
    }
    let a_chars: Vec<char> = a.chars().collect();
    let b_chars: Vec<char> = b.chars().collect();
    let dist = levenshtein(&a_chars, &b_chars);
    let max_len = a_chars.len().max(b_chars.len()) as f64;
    (1.0 - (dist as f64 / max_len)).max(0.0)
}

fn levenshtein(a: &[char], b: &[char]) -> usize {
    if a.is_empty() {
        return b.len();
    }
    if b.is_empty() {
        return a.len();
    }
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    let mut curr = vec![0usize; b.len() + 1];
    for (i, ca) in a.iter().enumerate() {
        curr[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let cost = usize::from(ca != cb);
            curr[j + 1] = (prev[j + 1] + 1).min(curr[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    prev[b.len()]
}

fn format_release_score_reason(score: ReleaseScore, best_total: f64) -> String {
    format!(
        "score {:.3} (track_count {:.2}, duration {:.2}, title {:.2}, artist {:.2}, preference {:.2}); best {:.3}",
        score.total,
        score.track_count,
        score.duration,
        score.title,
        score.artist,
        score.preference,
        best_total
    )
}

fn format_release_rejection_reason(score: ReleaseScore, best_total: f64, margin: f64) -> String {
    format!(
        "rejected: score {:.3} (track_count {:.2}, duration {:.2}, title {:.2}, artist {:.2}, preference {:.2}); best {:.3}; margin {:.3}",
        score.total,
        score.track_count,
        score.duration,
        score.title,
        score.artist,
        score.preference,
        best_total,
        margin
    )
}

fn report_release_non_chosen(
    diagnostics: &mut Vec<ResolutionDiagnostic>,
    context: &str,
    chosen_id: &str,
    releases: &[Release],
) {
    let mut non_chosen = releases
        .iter()
        .filter(|release| release.id != chosen_id)
        .map(|release| release.id.clone())
        .collect::<BTreeSet<_>>();
    non_chosen.remove(chosen_id);
    if non_chosen.is_empty() {
        return;
    }
    let names = non_chosen.into_iter().collect::<Vec<_>>().join(", ");
    diagnostics.push(ResolutionDiagnostic::Info(format!(
        "{context}; chose '{chosen_id}'; non-chosen candidates: {names}"
    )));
}

fn report_release_selection(
    diagnostics: &mut Vec<ResolutionDiagnostic>,
    recording_id: &str,
    selection: &ReleaseSelection<'_>,
) {
    if let Some(chosen) = selection.chosen {
        if selection.rejected.is_empty() {
            diagnostics.push(ResolutionDiagnostic::Info(selection.reason.clone()));
        } else {
            let names = selection
                .rejected
                .iter()
                .map(|(r, reason)| format!("{} ({reason})", r.id))
                .collect::<Vec<_>>()
                .join(", ");
            diagnostics.push(ResolutionDiagnostic::Info(format!(
                "{}; non-chosen candidates: {names}",
                selection.reason
            )));
        }
        let _ = chosen;
    } else {
        let reason = &selection.reason;
        let candidate_names = selection
            .rejected
            .iter()
            .map(|(r, r_reason)| format!("{} ({r_reason})", r.id))
            .collect::<Vec<_>>()
            .join(", ");
        let recording_url = format!("https://musicbrainz.org/recording/{recording_id}");
        if candidate_names.is_empty() {
            diagnostics
                .push(ResolutionDiagnostic::Warn(format!("{reason}; recording: {recording_url}")));
        } else {
            diagnostics.push(ResolutionDiagnostic::Warn(format!(
                "{reason}; recording: {recording_url}; candidates: {candidate_names}"
            )));
        }
    }
}

fn select_discid_release(
    releases: &[Release],
    media_facts: &MediaFacts,
    discid: &str,
    diagnostics: &mut Vec<ResolutionDiagnostic>,
) -> anyhow::Result<Release> {
    if releases.is_empty() {
        bail!("discid '{discid}' did not resolve to any release");
    }
    if releases.len() == 1 {
        return Ok(releases[0].clone());
    }

    let matched = discid_releases_matching_media(releases, media_facts);
    if matched.len() == 1 {
        let chosen = matched[0].clone();
        let reason = discid_match_reason(media_facts);
        report_ambiguity(
            diagnostics,
            &format!("discid '{discid}' resolved to multiple releases"),
            &chosen.id,
            releases.iter().map(|r| r.id.as_str()),
            &reason,
        );
        return Ok(chosen);
    }

    let candidates: Vec<&Release> =
        if matched.is_empty() { releases.iter().collect() } else { matched.iter().collect() };
    let mut sorted = candidates.into_iter().cloned().collect::<Vec<_>>();
    sorted.sort_by(|a, b| a.id.cmp(&b.id));
    let chosen = sorted.remove(0);
    report_ambiguity(
        diagnostics,
        &format!("discid '{discid}' resolved to multiple releases"),
        &chosen.id,
        releases.iter().map(|r| r.id.as_str()),
        "deterministically (lowest MBID) because nothing could be eliminated by media track count/total duration",
    );
    Ok(chosen)
}

fn discid_match_reason(media_facts: &MediaFacts) -> String {
    let mut parts = Vec::new();
    if let Some(track_count) = media_facts.track_count {
        parts.push(format!("track count {track_count}"));
    }
    if let Some(duration_ms) = media_facts.duration_ms {
        parts.push(format!("total duration {duration_ms}ms"));
    }
    if parts.is_empty() {
        "by media match".to_string()
    } else {
        format!("by media match ({})", parts.join(", "))
    }
}

fn discid_releases_matching_media(releases: &[Release], media_facts: &MediaFacts) -> Vec<Release> {
    let has_track_count = media_facts.track_count.is_some();
    let has_duration = media_facts.duration_ms.is_some();
    if !has_track_count && !has_duration {
        return Vec::new();
    }

    releases
        .iter()
        .filter(|release| discid_release_matches_media(release, media_facts))
        .cloned()
        .collect()
}

fn discid_release_matches_media(release: &Release, media_facts: &MediaFacts) -> bool {
    let Some(media) = release.media.as_ref().filter(|m| !m.is_empty()) else {
        return false;
    };

    if let Some(expected_count) = media_facts.track_count {
        let count_matches = media.iter().any(|medium| medium.track_count == expected_count)
            || media.iter().map(|medium| medium.track_count).sum::<u32>() == expected_count;
        if !count_matches {
            return false;
        }
    }

    if let Some(expected_duration_ms) = media_facts.duration_ms {
        let Some(total_duration_ms) = release_total_duration_ms(release) else {
            return false;
        };
        let delta = total_duration_ms.abs_diff(expected_duration_ms);
        let tolerance = 10_000_u32.max(expected_duration_ms / 10);
        if delta > tolerance {
            return false;
        }
    }

    true
}

fn release_total_duration_ms(release: &Release) -> Option<u32> {
    let media = release.media.as_ref()?;
    let mut total: u32 = 0;
    let mut saw_any = false;
    for medium in media {
        let tracks = medium.tracks.as_ref()?;
        for track in tracks {
            let length = track.length?;
            total = total.saturating_add(length);
            saw_any = true;
        }
    }
    if saw_any { Some(total) } else { None }
}

async fn hydrate_release_group(
    fetch: &dyn ResolutionFetch,
    state: &mut ResolutionState,
) -> anyhow::Result<()> {
    if state.release_group.is_some() {
        return Ok(());
    }
    if let Some(release) = state.release.as_ref()
        && let Some(rg) = release.release_group.clone()
    {
        state.release_group = Some(rg);
        return Ok(());
    }
    let Some(rg_mbid) = state.release_group_mbid.as_ref() else {
        return Ok(());
    };
    let release_group = fetch
        .fetch_release_group(&rg_mbid.value)
        .await
        .with_context(|| format!("fetching MusicBrainz release group '{}'", rg_mbid.value))?;
    state.release_group = Some(release_group);
    Ok(())
}

fn resolve_track_slot(
    identifiers: &MediaIdentifiers,
    media_facts: &MediaFacts,
    state: &mut ResolutionState,
    diagnostics: &mut Vec<ResolutionDiagnostic>,
) {
    let Some(release) = state.release.as_ref() else {
        return;
    };
    let Some(recording) = state.recording.as_ref() else {
        return;
    };

    let explicit_track =
        identifiers.explicit_musicbrainz_track_id().map(crate::config::source_types::Mbid::as_str);
    if let Some(track_mbid) = explicit_track {
        if let Some(track) = find_track_by_track_mbid(release, track_mbid) {
            if let Some(track_recording) = track.recording_mbid.as_deref()
                && track_recording != recording.id
            {
                diagnostics.push(ResolutionDiagnostic::Warn(format!(
                        "musicbrainz_track_id '{track_mbid}' belongs to recording '{track_recording}', not resolved recording '{}'",
                        recording.id
                    )));
                return;
            }
            state.track = Some(track);
            return;
        }
        diagnostics.push(ResolutionDiagnostic::Warn(format!(
            "musicbrainz_track_id '{track_mbid}' was not found in release '{}'",
            release.id
        )));
        return;
    }

    let candidates = tracks_for_recording(release, &recording.id);
    if candidates.is_empty() {
        return;
    }
    if candidates.len() == 1 {
        state.track = Some(candidates[0].clone());
        return;
    }

    if let Some(track_number) = media_facts.track_number {
        let disc = media_facts.disc_number.unwrap_or(1);
        let matched = candidates
            .iter()
            .filter(|track| {
                track.disc_number == disc && track_number_matches(&track.track_number, track_number)
            })
            .cloned()
            .collect::<Vec<_>>();
        if matched.len() == 1 {
            let chosen = matched[0].clone();
            report_track_ambiguity(diagnostics, &chosen, &candidates, "file track number");
            state.track = Some(chosen);
            return;
        }
    }

    if let Some(duration_ms) = media_facts.duration_ms {
        let matched = candidates
            .iter()
            .filter(|track| track_duration_matches(release, track, duration_ms))
            .cloned()
            .collect::<Vec<_>>();
        if matched.len() == 1 {
            let chosen = matched[0].clone();
            report_track_ambiguity(diagnostics, &chosen, &candidates, "duration");
            state.track = Some(chosen);
            return;
        }
    }

    diagnostics.push(ResolutionDiagnostic::Warn(format!(
        "could not determine track slot for recording '{}' in release '{}': {} candidates; set musicbrainz_track_id to pin the track",
        recording.id,
        release.id,
        candidates.len()
    )));
}

fn report_track_ambiguity(
    diagnostics: &mut Vec<ResolutionDiagnostic>,
    chosen: &ResolvedTrack,
    candidates: &[ResolvedTrack],
    reason: &str,
) {
    let non_chosen = candidates
        .iter()
        .filter(|track| track.track_mbid != chosen.track_mbid)
        .map(|track| track.track_mbid.clone())
        .collect::<BTreeSet<_>>();
    if non_chosen.is_empty() {
        return;
    }
    let names = non_chosen.into_iter().collect::<Vec<_>>().join(", ");
    diagnostics.push(ResolutionDiagnostic::Info(format!(
        "selected track '{}' by {reason}; non-chosen candidates: {names}",
        chosen.track_mbid
    )));
}

fn track_number_matches(track_number: &str, file_track_number: u32) -> bool {
    track_number.trim().parse::<u32>().is_ok_and(|parsed| parsed == file_track_number)
}

fn track_duration_matches(release: &Release, track: &ResolvedTrack, duration_ms: u32) -> bool {
    let Some(length) = find_track_length_ms(release, &track.track_mbid) else {
        return false;
    };
    let delta = length.abs_diff(duration_ms);
    let tolerance = 10_000_u32.max(length / 10);
    delta <= tolerance
}

fn find_track_length_ms(release: &Release, track_mbid: &str) -> Option<u32> {
    release
        .media
        .as_ref()?
        .iter()
        .flat_map(|m| m.tracks.iter().flatten())
        .find_map(|track| if track.id == track_mbid { track.length } else { None })
}

fn find_track_by_track_mbid(release: &Release, track_mbid: &str) -> Option<ResolvedTrack> {
    for medium in release.media.as_ref()? {
        let tracks = medium.tracks.as_ref()?;
        for track in tracks {
            if track.id == track_mbid {
                return Some(ResolvedTrack {
                    track_mbid: track.id.clone(),
                    recording_mbid: track.recording.as_ref().map(|r| r.id.clone()),
                    track_number: track.number.clone(),
                    disc_number: medium.position.unwrap_or(1),
                    total_tracks: Some(medium.track_count),
                    total_discs: medium.disc_count,
                });
            }
        }
    }
    None
}

fn tracks_for_recording(release: &Release, recording_mbid: &str) -> Vec<ResolvedTrack> {
    let mut found = Vec::new();
    let Some(media) = release.media.as_ref() else {
        return found;
    };
    for medium in media {
        let Some(tracks) = medium.tracks.as_ref() else {
            continue;
        };
        for track in tracks {
            let Some(recording) = track.recording.as_ref() else {
                continue;
            };
            if recording.id != recording_mbid {
                continue;
            }
            found.push(ResolvedTrack {
                track_mbid: track.id.clone(),
                recording_mbid: Some(recording.id.clone()),
                track_number: track.number.clone(),
                disc_number: medium.position.unwrap_or(1),
                total_tracks: Some(medium.track_count),
                total_discs: medium.disc_count,
            });
        }
    }
    found
}

#[cfg(test)]
mod tests {
    #![expect(
        clippy::similar_names,
        clippy::unreadable_literal,
        reason = "test fixtures use compact ids and literals"
    )]
    use super::*;
    use crate::config::{DiscId, IdentifierIntent, Isrc, Iswc, Mbid, MediaIdentifiers};
    use musicbrainz_rs::entity::date_string::DateString;
    use musicbrainz_rs::entity::release::ReleaseStatus;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    fn mbid(s: &str) -> Mbid {
        Mbid::parse(s).expect("valid mbid")
    }

    fn recording(id: &str, title: &str) -> Recording {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "title": title,
        }))
        .expect("recording json")
    }

    fn recording_with_releases(id: &str, title: &str, releases: Vec<Release>) -> Recording {
        let mut r = recording(id, title);
        r.releases = Some(releases);
        r
    }

    fn release(id: &str, title: &str) -> Release {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "title": title,
            "status-id": null,
            "packaging-id": null,
        }))
        .expect("release json")
    }

    fn release_with_media(id: &str, title: &str, recording_id: &str, track_id: &str) -> Release {
        release_with_media_tracks(
            id,
            title,
            vec![(track_id.to_string(), recording_id.to_string(), "1".to_string(), 180_000_u32)],
        )
    }

    fn release_with_media_tracks(
        id: &str,
        title: &str,
        tracks: Vec<(String, String, String, u32)>,
    ) -> Release {
        let tracks_json = tracks
            .into_iter()
            .enumerate()
            .map(|(idx, (track_id, recording_id, number, length))| {
                serde_json::json!({
                    "id": track_id,
                    "title": format!("Track {}", idx + 1),
                    "number": number,
                    "length": length,
                    "position": idx + 1,
                    "artist-credit": null,
                    "recording": {
                        "id": recording_id,
                        "title": "Recording"
                    }
                })
            })
            .collect::<Vec<_>>();
        let track_count = u32::try_from(tracks_json.len()).unwrap_or(u32::MAX);
        serde_json::from_value(serde_json::json!({
            "id": id,
            "title": title,
            "status-id": null,
            "packaging-id": null,
            "media": [{
                "id": "medium-1",
                "discs": null,
                "title": null,
                "position": 1,
                "track-count": track_count,
                "disc-count": 1,
                "format-id": null,
                "format": null,
                "track-offset": null,
                "tracks": tracks_json
            }]
        }))
        .expect("release with media json")
    }

    fn release_group(id: &str, title: &str) -> ReleaseGroup {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "title": title,
            "primary-type-id": null,
            "secondary-type-ids": [],
            "secondary-types": [],
            "disambiguation": "",
        }))
        .expect("release group json")
    }

    #[derive(Default)]
    struct FakeFetch {
        recordings: BTreeMap<String, Recording>,
        releases: BTreeMap<String, Release>,
        release_groups: BTreeMap<String, ReleaseGroup>,
        discid: BTreeMap<String, Vec<Release>>,
        isrc: BTreeMap<String, Vec<Recording>>,
        iswc: BTreeMap<String, Vec<Recording>>,
        acoustid: Option<AcoustIdHint>,
        calls: Mutex<Vec<String>>,
    }

    impl FakeFetch {
        fn with_recording(mut self, r: Recording) -> Self {
            self.recordings.insert(r.id.clone(), r);
            self
        }
        fn with_release(mut self, r: Release) -> Self {
            self.releases.insert(r.id.clone(), r);
            self
        }
        fn with_release_group(mut self, rg: ReleaseGroup) -> Self {
            self.release_groups.insert(rg.id.clone(), rg);
            self
        }
        fn with_discid(mut self, discid: &str, releases: Vec<Release>) -> Self {
            self.discid.insert(discid.to_string(), releases);
            self
        }
        fn with_isrc(mut self, isrc: &str, recordings: Vec<Recording>) -> Self {
            self.isrc.insert(isrc.to_string(), recordings);
            self
        }
        fn with_iswc(mut self, iswc: &str, recordings: Vec<Recording>) -> Self {
            self.iswc.insert(iswc.to_string(), recordings);
            self
        }
        fn with_acoustid(mut self, hint: AcoustIdHint) -> Self {
            self.acoustid = Some(hint);
            self
        }
    }

    #[async_trait]
    impl ResolutionFetch for FakeFetch {
        async fn fetch_recording(&self, mbid: &str) -> anyhow::Result<Recording> {
            self.calls.lock().unwrap().push(format!("recording:{mbid}"));
            self.recordings
                .get(mbid)
                .cloned()
                .with_context(|| format!("missing fake recording {mbid}"))
        }
        async fn fetch_release(&self, mbid: &str) -> anyhow::Result<Release> {
            self.calls.lock().unwrap().push(format!("release:{mbid}"));
            self.releases.get(mbid).cloned().with_context(|| format!("missing fake release {mbid}"))
        }
        async fn fetch_release_group(&self, mbid: &str) -> anyhow::Result<ReleaseGroup> {
            self.calls.lock().unwrap().push(format!("release_group:{mbid}"));
            self.release_groups
                .get(mbid)
                .cloned()
                .with_context(|| format!("missing fake release_group {mbid}"))
        }
        async fn lookup_discid(&self, discid: &str) -> anyhow::Result<Vec<Release>> {
            self.calls.lock().unwrap().push(format!("discid:{discid}"));
            self.discid.get(discid).cloned().context("missing fake discid")
        }
        async fn lookup_isrc(&self, isrc: &str) -> anyhow::Result<Vec<Recording>> {
            self.calls.lock().unwrap().push(format!("isrc:{isrc}"));
            self.isrc.get(isrc).cloned().context("missing fake isrc")
        }
        async fn lookup_iswc(&self, iswc: &str) -> anyhow::Result<Vec<Recording>> {
            self.calls.lock().unwrap().push(format!("iswc:{iswc}"));
            self.iswc.get(iswc).cloned().context("missing fake iswc")
        }
        async fn lookup_acoustid(&self) -> anyhow::Result<AcoustIdHint> {
            self.calls.lock().unwrap().push("acoustid".to_string());
            self.acoustid.clone().context("missing fake acoustid")
        }
    }

    fn ids() -> (String, String, String, String) {
        (
            "11111111-1111-1111-1111-111111111111".to_string(),
            "22222222-2222-2222-2222-222222222222".to_string(),
            "33333333-3333-3333-3333-333333333333".to_string(),
            "44444444-4444-4444-4444-444444444444".to_string(),
        )
    }

    fn release_with(
        id: &str,
        date: &str,
        country: &str,
        _track_number: u32,
        track_count: u32,
    ) -> Release {
        let tracks: Vec<serde_json::Value> = (1..=track_count)
            .map(|n| {
                serde_json::json!({
                    "id": format!("track-{id}-{n}"),
                    "title": format!("Track {n}"),
                    "number": n.to_string(),
                    "length": 180_000u32,
                    "position": n,
                    "artist-credit": null,
                    "recording": {
                        "id": "11111111-1111-1111-1111-111111111111",
                        "title": "Recording"
                    }
                })
            })
            .collect();
        serde_json::from_value(serde_json::json!({
            "id": id,
            "title": "Release",
            "status-id": null,
            "packaging-id": null,
            "status": "Official",
            "date": date,
            "country": country,
            "media": [{
                "id": format!("medium-{id}"),
                "discs": null,
                "title": null,
                "position": 1,
                "track-count": track_count,
                "disc-count": 1,
                "format-id": null,
                "format": null,
                "track-offset": null,
                "tracks": tracks
            }]
        }))
        .expect("release_with json")
    }

    fn track_facts() -> MediaFacts {
        MediaFacts {
            track_number: Some(1),
            track_count: Some(2),
            duration_ms: Some(180_000),
            title: Some("Recording".to_string()),
            artist: Some("Artist".to_string()),
            ..MediaFacts::default()
        }
    }

    fn weak_candidate() -> Release {
        serde_json::from_value(serde_json::json!({
            "id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            "title": "Unrelated Compilation",
            "status-id": null,
            "packaging-id": null,
            "status": "Bootleg",
            "date": "1990",
            "country": "XX",
            "media": [{
                "id": "medium-weak",
                "discs": null,
                "title": null,
                "position": 1,
                "track-count": 99,
                "disc-count": 1,
                "format-id": null,
                "format": null,
                "track-offset": null,
                "tracks": [{
                    "id": "track-weak-1",
                    "title": "Something Else",
                    "number": "50",
                    "length": 30_000u32,
                    "position": 1,
                    "artist-credit": null,
                    "recording": {
                        "id": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
                        "title": "Other"
                    }
                }]
            }]
        }))
        .expect("weak candidate json")
    }

    #[test]
    fn auto_prefers_the_single_over_a_year_only_compilation() {
        let single = release_with("dbb9ee96-4b20-42a3-a326-5b250a22c5f9", "1987-07-27", "GB", 1, 2);
        let compilation =
            release_with("17a5a854-be72-4a96-a8ab-1999b88232d1", "1987", "DE", 16, 16);
        let candidates = [compilation, single];
        let facts = track_facts();
        let selection = select_release(&candidates, &facts, &IdentifierIntent::Infer);
        assert_eq!(
            selection.chosen.map(|r| r.id.as_str()),
            Some("dbb9ee96-4b20-42a3-a326-5b250a22c5f9")
        );
        assert_eq!(selection.rejected.len(), 1, "every non-chosen candidate must be reported");
    }

    #[test]
    fn auto_reports_no_release_instead_of_fabricating_one() {
        let candidates = [weak_candidate()];
        let facts = track_facts();
        let selection = select_release(&candidates, &facts, &IdentifierIntent::Infer);
        assert_eq!(selection.chosen, None, "a below-floor match must not become a release");
        assert!(
            selection.reason.contains("min_similarity"),
            "the reason must name the floor that rejected it"
        );
    }

    #[test]
    fn a_year_only_date_never_outranks_a_full_date() {
        assert!(better_date("1987-07-27", "1987"), "a full date is more precise than a year");
    }

    #[tokio::test]
    async fn recording_id_alone_yields_full_triple() {
        let (rec_id, rel_id, rg_id, track_id) = ids();
        let mut rel = release_with_media(&rel_id, "Release", &rec_id, &track_id);
        rel.release_group = Some(release_group(&rg_id, "RG"));
        let rec = recording_with_releases(&rec_id, "Recording", vec![release(&rel_id, "Release")]);
        let fetch = FakeFetch::default()
            .with_recording(rec)
            .with_release(rel.clone())
            .with_release_group(release_group(&rg_id, "RG"));

        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(&rec_id)),
            ),
            ..MediaIdentifiers::default()
        };
        let resolution =
            resolve_identity(&identifiers, &MediaFacts::default(), &fetch).await.expect("resolve");

        assert_eq!(resolution.recording.id, rec_id);
        assert_eq!(resolution.release.as_ref().map(|r| r.id.as_str()), Some(rel_id.as_str()));
        assert_eq!(
            resolution.release_group.as_ref().map(|rg| rg.id.as_str()),
            Some(rg_id.as_str())
        );
        assert_eq!(
            resolution.track.as_ref().map(|t| t.track_mbid.as_str()),
            Some(track_id.as_str())
        );
    }

    #[tokio::test]
    async fn release_hint_beats_earliest_official_rule() {
        let (rec_id, hinted_rel, official_rel, track_id) = ids();
        let hinted = release_with_media(&hinted_rel, "Hinted", &rec_id, &track_id);
        let mut official = release_with_media(
            &official_rel,
            "Official",
            &rec_id,
            "55555555-5555-5555-5555-555555555555",
        );
        official.status = Some(ReleaseStatus::Official);
        official.date = Some(DateString("1990-01-01".to_string()));
        let mut hinted_dated = hinted.clone();
        hinted_dated.status = Some(ReleaseStatus::Official);
        hinted_dated.date = Some(DateString("2000-01-01".to_string()));

        let rec = recording_with_releases(
            &rec_id,
            "Recording",
            vec![official.clone(), hinted_dated.clone()],
        );
        let fetch = FakeFetch::default()
            .with_recording(rec)
            .with_release(hinted_dated.clone())
            .with_release(official.clone())
            .with_acoustid(AcoustIdHint {
                recording_mbid: Some(rec_id.clone()),
                release_mbid: Some(hinted_rel.clone()),
            });

        let resolution =
            resolve_identity(&MediaIdentifiers::default(), &MediaFacts::default(), &fetch)
                .await
                .expect("resolve");

        assert_eq!(resolution.release.as_ref().map(|r| r.id.as_str()), Some(hinted_rel.as_str()));
        assert!(
            resolution
                .diagnostics
                .iter()
                .any(|d| !d.is_warn() && d.message().contains("release hint"))
        );
    }

    #[tokio::test]
    async fn mismatched_release_and_recording_is_error() {
        let (rec_id, rel_id, _rg, track_id) = ids();
        let rel = release_with_media(
            &rel_id,
            "Release",
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            &track_id,
        );
        let rec = recording(&rec_id, "Recording");
        let fetch = FakeFetch::default().with_recording(rec).with_release(rel);
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(&rec_id)),
            ),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(ReleaseChoice::Explicit(
                mbid(&rel_id),
            )),
            ..MediaIdentifiers::default()
        };
        let err = resolve_identity(&identifiers, &MediaFacts::default(), &fetch)
            .await
            .expect_err("must fail");
        let msg = format!("{err:#}");
        assert!(msg.contains("contradictory"), "{msg}");
        assert!(msg.contains(&rel_id), "{msg}");
        assert!(msg.contains(&rec_id), "{msg}");
    }

    #[tokio::test]
    async fn all_identifiers_none_is_refused() {
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            musicbrainz_track_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            iswc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
        };
        let fetch = FakeFetch::default();
        let err = resolve_identity(&identifiers, &MediaFacts::default(), &fetch)
            .await
            .expect_err("must fail");
        let msg = format!("{err:#}");
        assert!(msg.contains("all identifiers are set to 'none'"), "{msg}");
    }

    #[tokio::test]
    async fn ambiguity_warns_naming_every_candidate() {
        let rec_a = "11111111-1111-1111-1111-111111111111";
        let rec_b = "22222222-2222-2222-2222-222222222222";
        let rec_c = "33333333-3333-3333-3333-333333333333";
        let isrc = Isrc::parse("USRB10603629").expect("isrc");
        let mut fetch = FakeFetch::default();
        fetch.isrc.insert(
            isrc.as_str().to_string(),
            vec![recording(rec_b, "B"), recording(rec_a, "A"), recording(rec_c, "C")],
        );
        // chosen deterministically is lowest MBID => rec_a
        fetch = fetch.with_recording(recording_with_releases(rec_a, "A", vec![]));
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Infer),
            isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(isrc)),
            ..MediaIdentifiers::default()
        };
        let resolution =
            resolve_identity(&identifiers, &MediaFacts::default(), &fetch).await.expect("resolve");
        assert_eq!(resolution.recording.id, rec_a);
        let warn = resolution.diagnostics.iter().find(|d| d.is_warn()).expect("warning");
        let msg = warn.message();
        assert!(msg.contains(rec_b), "{msg}");
        assert!(msg.contains(rec_c), "{msg}");
        assert!(!msg.contains("non-chosen candidates:") || msg.contains(rec_b), "{msg}");
    }

    #[tokio::test]
    async fn auto_selection_tiebreak_is_deterministic_and_reports_non_chosen() {
        let (rec_id, rel_late, rel_early, track_id) = ids();
        let mut late_official = release_with_media(&rel_late, "Late Official", &rec_id, &track_id);
        late_official.status = Some(ReleaseStatus::Official);
        late_official.date = Some(DateString("2020-01-01".to_string()));
        let mut early_official = release_with_media(
            &rel_early,
            "Early Official",
            &rec_id,
            "55555555-5555-5555-5555-555555555555",
        );
        early_official.status = Some(ReleaseStatus::Official);
        early_official.date = Some(DateString("2000-01-01".to_string()));
        // API order puts late first; when similarity is equal the lower MBID wins.
        let rec = recording_with_releases(
            &rec_id,
            "Rec",
            vec![late_official.clone(), early_official.clone()],
        );
        let fetch = FakeFetch::default()
            .with_recording(rec)
            .with_release(late_official)
            .with_release(early_official);
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(&rec_id)),
            ),
            ..MediaIdentifiers::default()
        };
        let resolution =
            resolve_identity(&identifiers, &MediaFacts::default(), &fetch).await.expect("resolve");
        assert_eq!(resolution.release.as_ref().map(|r| r.id.as_str()), Some(rel_late.as_str()));
        let info = resolution.diagnostics.iter().find(|d| !d.is_warn()).expect("info");
        assert!(info.message().contains(&rel_early), "{}", info.message());
    }

    #[tokio::test]
    async fn explicit_track_id_wins() {
        let rec_id = "11111111-1111-1111-1111-111111111111";
        let rel_id = "22222222-2222-2222-2222-222222222222";
        let track_a = "33333333-3333-3333-3333-333333333333";
        let track_b = "44444444-4444-4444-4444-444444444444";
        let rel: Release = serde_json::from_value(serde_json::json!({
            "id": rel_id,
            "title": "R",
            "status-id": null,
            "packaging-id": null,
            "media": [{
                "id": "m1", "position": 1, "track-count": 2, "disc-count": 1,
                "discs": null, "title": null, "format-id": null, "format": null, "track-offset": null,
                "tracks": [
                    {"id": track_a, "title": "A", "number": "1", "length": 100000, "position": 1, "artist-credit": null,
                     "recording": {"id": rec_id, "title": "Rec"}},
                    {"id": track_b, "title": "B", "number": "2", "length": 100000, "position": 2, "artist-credit": null,
                     "recording": {"id": rec_id, "title": "Rec"}}
                ]
            }]
        })).expect("rel");
        let rec = recording_with_releases(rec_id, "Rec", vec![release(rel_id, "R")]);
        let fetch = FakeFetch::default().with_recording(rec).with_release(rel);
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(rec_id)),
            ),
            musicbrainz_track_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                mbid(track_b),
            )),
            ..MediaIdentifiers::default()
        };
        let resolution = resolve_identity(
            &identifiers,
            &MediaFacts { track_number: Some(1), ..MediaFacts::default() },
            &fetch,
        )
        .await
        .expect("resolve");
        assert_eq!(resolution.track.as_ref().map(|t| t.track_mbid.as_str()), Some(track_b));
    }

    #[tokio::test]
    async fn track_number_from_file_selects_track() {
        let rec_id = "11111111-1111-1111-1111-111111111111";
        let rel_id = "22222222-2222-2222-2222-222222222222";
        let track_a = "33333333-3333-3333-3333-333333333333";
        let track_b = "44444444-4444-4444-4444-444444444444";
        let rel: Release = serde_json::from_value(serde_json::json!({
            "id": rel_id,
            "title": "R",
            "status-id": null,
            "packaging-id": null,
            "media": [{
                "id": "m1", "position": 1, "track-count": 2, "disc-count": 1,
                "discs": null, "title": null, "format-id": null, "format": null, "track-offset": null,
                "tracks": [
                    {"id": track_a, "title": "A", "number": "1", "length": 100000, "position": 1, "artist-credit": null,
                     "recording": {"id": rec_id, "title": "Rec"}},
                    {"id": track_b, "title": "B", "number": "2", "length": 100000, "position": 2, "artist-credit": null,
                     "recording": {"id": rec_id, "title": "Rec"}}
                ]
            }]
        })).expect("rel");
        let rec = recording_with_releases(rec_id, "Rec", vec![release(rel_id, "R")]);
        let fetch = FakeFetch::default().with_recording(rec).with_release(rel);
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(rec_id)),
            ),
            ..MediaIdentifiers::default()
        };
        let resolution = resolve_identity(
            &identifiers,
            &MediaFacts { track_number: Some(2), disc_number: Some(1), ..MediaFacts::default() },
            &fetch,
        )
        .await
        .expect("resolve");
        assert_eq!(resolution.track.as_ref().map(|t| t.track_mbid.as_str()), Some(track_b));
        assert!(
            resolution.diagnostics.iter().any(|d| d.message().contains(track_a)),
            "a diagnostic must mention the unchosen track: {:?}",
            resolution
                .diagnostics
                .iter()
                .map(super::ResolutionDiagnostic::message)
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn duration_within_tolerance_selects_track() {
        let rec_id = "11111111-1111-1111-1111-111111111111";
        let rel_id = "22222222-2222-2222-2222-222222222222";
        let track_a = "33333333-3333-3333-3333-333333333333";
        let track_b = "44444444-4444-4444-4444-444444444444";
        let rel: Release = serde_json::from_value(serde_json::json!({
            "id": rel_id, "title": "R", "status-id": null, "packaging-id": null,
            "media": [{
                "id": "m1", "position": 1, "track-count": 2, "disc-count": 1,
                "discs": null, "title": null, "format-id": null, "format": null, "track-offset": null,
                "tracks": [
                    {"id": track_a, "title": "A", "number": "A1", "length": 100000, "position": 1, "artist-credit": null,
                     "recording": {"id": rec_id, "title": "Rec"}},
                    {"id": track_b, "title": "B", "number": "A2", "length": 200000, "position": 2, "artist-credit": null,
                     "recording": {"id": rec_id, "title": "Rec"}}
                ]
            }]
        })).expect("rel");
        let rec = recording_with_releases(rec_id, "Rec", vec![release(rel_id, "R")]);
        let fetch = FakeFetch::default().with_recording(rec).with_release(rel);
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(rec_id)),
            ),
            ..MediaIdentifiers::default()
        };
        let resolution = resolve_identity(
            &identifiers,
            &MediaFacts { duration_ms: Some(205000), ..MediaFacts::default() },
            &fetch,
        )
        .await
        .expect("resolve");
        assert_eq!(resolution.track.as_ref().map(|t| t.track_mbid.as_str()), Some(track_b));
    }

    #[tokio::test]
    async fn no_track_match_warns_and_never_assumes_track_1() {
        let rec_id = "11111111-1111-1111-1111-111111111111";
        let rel_id = "22222222-2222-2222-2222-222222222222";
        let track_a = "33333333-3333-3333-3333-333333333333";
        let track_b = "44444444-4444-4444-4444-444444444444";
        let rel: Release = serde_json::from_value(serde_json::json!({
            "id": rel_id, "title": "R", "status-id": null, "packaging-id": null,
            "media": [{
                "id": "m1", "position": 1, "track-count": 2, "disc-count": 1,
                "discs": null, "title": null, "format-id": null, "format": null, "track-offset": null,
                "tracks": [
                    {"id": track_a, "title": "A", "number": "A1", "length": 100000, "position": 1, "artist-credit": null,
                     "recording": {"id": rec_id, "title": "Rec"}},
                    {"id": track_b, "title": "B", "number": "A2", "length": 200000, "position": 2, "artist-credit": null,
                     "recording": {"id": rec_id, "title": "Rec"}}
                ]
            }]
        })).expect("rel");
        let rec = recording_with_releases(rec_id, "Rec", vec![release(rel_id, "R")]);
        let fetch = FakeFetch::default().with_recording(rec).with_release(rel);
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(rec_id)),
            ),
            ..MediaIdentifiers::default()
        };
        let resolution =
            resolve_identity(&identifiers, &MediaFacts::default(), &fetch).await.expect("resolve");
        assert!(resolution.track.is_none(), "must not assume track 1");
        let warn = resolution.diagnostics.iter().find(|d| d.is_warn()).expect("warn");
        assert!(warn.message().contains("2 candidates"), "{}", warn.message());
        assert!(warn.message().contains("musicbrainz_track_id"), "{}", warn.message());
    }

    fn table_release(rec_id: &str, rel_id: &str, rg_id: &str, track_id: &str) -> Release {
        let mut rel = release_with_media(rel_id, "Release", rec_id, track_id);
        rel.release_group = Some(release_group(rg_id, "RG"));
        rel
    }

    /// Table-driven ladder coverage over `FakeFetch`.
    ///
    /// Each case pins the highest-contributing identifier source and expects the
    /// ladder to resolve the same full recording/release/release_group triple.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn ladder_is_table_driven_over_fake_fetch() {
        struct Case {
            name: &'static str,
            identifiers: MediaIdentifiers,
            fetch: FakeFetch,
        }

        let rec_id = "11111111-1111-1111-1111-111111111111";
        let rel_id = "22222222-2222-2222-2222-222222222222";
        let rg_id = "33333333-3333-3333-3333-333333333333";
        let track_id = "44444444-4444-4444-4444-444444444444";

        let full_rec = recording_with_releases(rec_id, "Rec", vec![release(rel_id, "Release")]);
        let full_rel = table_release(rec_id, rel_id, rg_id, track_id);
        let full_rg = release_group(rg_id, "RG");

        let sparse_isrc_rec = recording(rec_id, "Sparse ISRC Rec");
        let sparse_iswc_rec = recording(rec_id, "Sparse ISWC Rec");
        let discid_rel = table_release(rec_id, rel_id, rg_id, track_id);

        let cases = vec![
            Case {
                name: "explicit recording_id",
                identifiers: MediaIdentifiers {
                    musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                        IdentifierIntent::Explicit(mbid(rec_id)),
                    ),
                    ..MediaIdentifiers::default()
                },
                fetch: FakeFetch::default()
                    .with_recording(full_rec.clone())
                    .with_release(full_rel.clone())
                    .with_release_group(full_rg.clone()),
            },
            Case {
                name: "acoustid",
                identifiers: MediaIdentifiers::default(),
                fetch: FakeFetch::default()
                    .with_recording(full_rec.clone())
                    .with_release(full_rel.clone())
                    .with_release_group(full_rg.clone())
                    .with_acoustid(AcoustIdHint {
                        recording_mbid: Some(rec_id.to_string()),
                        release_mbid: Some(rel_id.to_string()),
                    }),
            },
            Case {
                name: "discid",
                identifiers: MediaIdentifiers {
                    discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                        DiscId::parse("XzPS7vW.HPHsYemQh0HBUGr8vuU-").expect("discid"),
                    )),
                    musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                        IdentifierIntent::Explicit(mbid(rec_id)),
                    ),
                    ..MediaIdentifiers::default()
                },
                fetch: FakeFetch::default()
                    .with_discid("XzPS7vW.HPHsYemQh0HBUGr8vuU-", vec![discid_rel.clone()])
                    .with_recording(full_rec.clone())
                    .with_release(discid_rel)
                    .with_release_group(full_rg.clone()),
            },
            Case {
                name: "isrc sparse lookup hydrates full recording",
                identifiers: MediaIdentifiers {
                    isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                        Isrc::parse("USRB10603629").expect("isrc"),
                    )),
                    // Recording is infer (not required) so AcoustID is not attempted;
                    // the test exercises the ISRC rung.
                    musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                        IdentifierIntent::Infer,
                    ),
                    ..MediaIdentifiers::default()
                },
                fetch: FakeFetch::default()
                    .with_isrc("USRB10603629", vec![sparse_isrc_rec])
                    .with_recording(full_rec.clone())
                    .with_release(full_rel.clone())
                    .with_release_group(full_rg.clone()),
            },
            Case {
                name: "iswc sparse lookup hydrates full recording",
                identifiers: MediaIdentifiers {
                    iswc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                        Iswc::parse("T-034.524.680-1").expect("iswc"),
                    )),
                    // Recording is infer (not required) so AcoustID is not attempted;
                    // the test exercises the ISWC rung.
                    musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                        IdentifierIntent::Infer,
                    ),
                    ..MediaIdentifiers::default()
                },
                fetch: FakeFetch::default()
                    .with_iswc("T-034.524.680-1", vec![sparse_iswc_rec])
                    .with_recording(full_rec)
                    .with_release(full_rel)
                    .with_release_group(full_rg),
            },
        ];

        for case in cases {
            let resolution =
                resolve_identity(&case.identifiers, &MediaFacts::default(), &case.fetch)
                    .await
                    .unwrap_or_else(|err| panic!("case '{}': {err:#}", case.name));
            assert_eq!(resolution.recording.id, rec_id, "case '{}'", case.name);
            assert_eq!(
                resolution.release.as_ref().map(|r| r.id.as_str()),
                Some(rel_id),
                "case '{}'",
                case.name
            );
            assert_eq!(
                resolution.release_group.as_ref().map(|rg| rg.id.as_str()),
                Some(rg_id),
                "case '{}'",
                case.name
            );
        }
    }

    #[tokio::test]
    async fn sparse_isrc_lookup_still_allows_release_inference() {
        let rec_id = "11111111-1111-1111-1111-111111111111";
        let rel_id = "22222222-2222-2222-2222-222222222222";
        let rg_id = "33333333-3333-3333-3333-333333333333";
        let track_id = "44444444-4444-4444-4444-444444444444";
        let sparse = recording(rec_id, "Sparse");
        let full = recording_with_releases(rec_id, "Full", vec![release(rel_id, "R")]);
        let rel = table_release(rec_id, rel_id, rg_id, track_id);
        let fetch = FakeFetch::default()
            .with_isrc("USRB10603629", vec![sparse])
            .with_recording(full)
            .with_release(rel)
            .with_release_group(release_group(rg_id, "RG"));
        let identifiers = MediaIdentifiers {
            isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Isrc::parse("USRB10603629").expect("isrc"),
            )),
            // Recording is infer (not required) so AcoustID is not attempted;
            // the test exercises the ISRC rung.
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Infer),
            ..MediaIdentifiers::default()
        };
        let resolution =
            resolve_identity(&identifiers, &MediaFacts::default(), &fetch).await.expect("resolve");
        assert_eq!(resolution.release.as_ref().map(|r| r.id.as_str()), Some(rel_id));
    }

    #[tokio::test]
    async fn discid_multi_release_ambiguity_warns_and_names_all_when_uneliminated() {
        let rec_id = "11111111-1111-1111-1111-111111111111";
        let late_id = "22222222-2222-2222-2222-222222222222";
        let early_id = "33333333-3333-3333-3333-333333333333";
        let track_late = "44444444-4444-4444-4444-444444444444";
        let track_early = "55555555-5555-5555-5555-555555555555";
        let mut late = release_with_media(late_id, "Late", rec_id, track_late);
        late.status = Some(ReleaseStatus::Official);
        late.date = Some(DateString("2020-01-01".to_string()));
        let mut early = release_with_media(early_id, "Early", rec_id, track_early);
        early.status = Some(ReleaseStatus::Official);
        early.date = Some(DateString("2000-01-01".to_string()));
        let rec = recording_with_releases(rec_id, "Rec", vec![release(early_id, "Early")]);
        let fetch = FakeFetch::default()
            .with_discid("XzPS7vW.HPHsYemQh0HBUGr8vuU-", vec![late.clone(), early.clone()])
            .with_recording(rec)
            .with_release(late.clone());
        let identifiers = MediaIdentifiers {
            discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                DiscId::parse("XzPS7vW.HPHsYemQh0HBUGr8vuU-").expect("discid"),
            )),
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(rec_id)),
            ),
            ..MediaIdentifiers::default()
        };
        let resolution =
            resolve_identity(&identifiers, &MediaFacts::default(), &fetch).await.expect("resolve");
        // No media facts can eliminate either candidate; D14 picks deterministic
        // lowest MBID and warns naming every non-chosen candidate.
        assert_eq!(resolution.release.as_ref().map(|r| r.id.as_str()), Some(late_id));
        let warn = resolution.diagnostics.iter().find(|d| d.is_warn()).expect("warn");
        let msg = warn.message();
        assert!(msg.contains("lowest MBID"), "{msg}");
        assert!(msg.contains(early_id), "{msg}");
    }

    #[tokio::test]
    async fn discid_release_group_conflict_is_reported() {
        let rec_id = "11111111-1111-1111-1111-111111111111";
        let rel_id = "22222222-2222-2222-2222-222222222222";
        let rg_discid = "33333333-3333-3333-3333-333333333333";
        let rg_explicit = "44444444-4444-4444-4444-444444444444";
        let track_id = "55555555-5555-5555-5555-555555555555";
        let mut rel = release_with_media(rel_id, "R", rec_id, track_id);
        rel.release_group = Some(release_group(rg_discid, "RG discid"));
        let rec = recording_with_releases(rec_id, "Rec", vec![release(rel_id, "R")]);
        let fetch = FakeFetch::default()
            .with_discid("XzPS7vW.HPHsYemQh0HBUGr8vuU-", vec![rel])
            .with_recording(rec)
            .with_release_group(release_group(rg_explicit, "RG explicit"));
        let identifiers = MediaIdentifiers {
            discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                DiscId::parse("XzPS7vW.HPHsYemQh0HBUGr8vuU-").expect("discid"),
            )),
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(rec_id)),
            ),
            musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(rg_explicit)),
            ),
            ..MediaIdentifiers::default()
        };
        let err = resolve_identity(&identifiers, &MediaFacts::default(), &fetch)
            .await
            .expect_err("conflict");
        let msg = format!("{err:#}");
        assert!(msg.contains("release_group"), "{msg}");
        assert!(msg.contains(rg_discid), "{msg}");
        assert!(msg.contains(rg_explicit), "{msg}");
    }

    #[tokio::test]
    async fn discid_multi_release_track_count_eliminates_to_one() {
        let rec_a = "11111111-1111-1111-1111-111111111111";
        let rec_b = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
        let rel_a = "22222222-2222-2222-2222-222222222222";
        let rel_b = "33333333-3333-3333-3333-333333333333";
        let rg_a = "44444444-4444-4444-4444-444444444444";
        let rg_b = "55555555-5555-5555-5555-555555555555";
        let track_a = "66666666-6666-6666-6666-666666666666";
        let track_b1 = "77777777-7777-7777-7777-777777777777";
        let track_b2 = "88888888-8888-8888-8888-888888888888";

        let mut rel_one_track = release_with_media(rel_a, "Single", rec_a, track_a);
        rel_one_track.release_group = Some(release_group(rg_a, "RG A"));
        let mut rel_two_tracks = release_with_media_tracks(
            rel_b,
            "Double",
            vec![
                (track_b1.to_string(), rec_b.to_string(), "1".to_string(), 120_000),
                (track_b2.to_string(), rec_b.to_string(), "2".to_string(), 121_000),
            ],
        );
        rel_two_tracks.release_group = Some(release_group(rg_b, "RG B"));

        let rec = recording_with_releases(rec_a, "Rec A", vec![release(rel_a, "Single")]);
        let fetch = FakeFetch::default()
            .with_discid(
                "XzPS7vW.HPHsYemQh0HBUGr8vuU-",
                vec![rel_two_tracks.clone(), rel_one_track.clone()],
            )
            .with_recording(rec)
            .with_release(rel_one_track)
            .with_release_group(release_group(rg_a, "RG A"));

        let identifiers = MediaIdentifiers {
            discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                DiscId::parse("XzPS7vW.HPHsYemQh0HBUGr8vuU-").expect("discid"),
            )),
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(rec_a)),
            ),
            ..MediaIdentifiers::default()
        };
        let resolution = resolve_identity(
            &identifiers,
            &MediaFacts { track_count: Some(1), ..MediaFacts::default() },
            &fetch,
        )
        .await
        .expect("resolve");
        assert_eq!(resolution.release.as_ref().map(|r| r.id.as_str()), Some(rel_a));
        let warn = resolution
            .diagnostics
            .iter()
            .find(|d| d.is_warn())
            .expect("warn for eliminated candidates");
        let msg = warn.message();
        assert!(msg.contains("track count"), "{msg}");
        assert!(msg.contains(rel_b), "{msg}");
    }

    #[tokio::test]
    async fn discid_multi_release_total_duration_eliminates_to_one() {
        let rec_a = "11111111-1111-1111-1111-111111111111";
        let rec_b = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
        let rel_short = "22222222-2222-2222-2222-222222222222";
        let rel_long = "33333333-3333-3333-3333-333333333333";
        let rg_short = "44444444-4444-4444-4444-444444444444";
        let track_short = "66666666-6666-6666-6666-666666666666";
        let track_long = "77777777-7777-7777-7777-777777777777";

        let mut short = release_with_media(rel_short, "Short", rec_a, track_short);
        short.release_group = Some(release_group(rg_short, "RG short"));
        let mut long = release_with_media(rel_long, "Long", rec_b, track_long);
        if let Some(media) = long.media.as_mut()
            && let Some(medium) = media.first_mut()
            && let Some(tracks) = medium.tracks.as_mut()
            && let Some(track) = tracks.first_mut()
        {
            track.length = Some(600_000);
        }

        let rec = recording_with_releases(rec_a, "Rec A", vec![release(rel_short, "Short")]);
        let fetch = FakeFetch::default()
            .with_discid("XzPS7vW.HPHsYemQh0HBUGr8vuU-", vec![long.clone(), short.clone()])
            .with_recording(rec)
            .with_release(short)
            .with_release_group(release_group(rg_short, "RG short"));

        let identifiers = MediaIdentifiers {
            discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                DiscId::parse("XzPS7vW.HPHsYemQh0HBUGr8vuU-").expect("discid"),
            )),
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(rec_a)),
            ),
            ..MediaIdentifiers::default()
        };
        let resolution = resolve_identity(
            &identifiers,
            &MediaFacts { duration_ms: Some(181_000), ..MediaFacts::default() },
            &fetch,
        )
        .await
        .expect("resolve");
        assert_eq!(resolution.release.as_ref().map(|r| r.id.as_str()), Some(rel_short));
        let warn = resolution
            .diagnostics
            .iter()
            .find(|d| d.is_warn())
            .expect("warn for eliminated candidates");
        assert!(warn.message().contains("total duration"), "{}", warn.message());
        assert!(warn.message().contains(rel_long), "{}", warn.message());
    }

    #[tokio::test]
    async fn discid_only_infers_recording_release_and_group() {
        let rec_id = "11111111-1111-1111-1111-111111111111";
        let rel_id = "22222222-2222-2222-2222-222222222222";
        let rg_id = "33333333-3333-3333-3333-333333333333";
        let track_id = "44444444-4444-4444-4444-444444444444";
        let mut rel = release_with_media(rel_id, "Release", rec_id, track_id);
        rel.release_group = Some(release_group(rg_id, "RG"));
        let rec = recording_with_releases(rec_id, "Rec", vec![release(rel_id, "Release")]);
        let fetch = FakeFetch::default()
            .with_discid("XzPS7vW.HPHsYemQh0HBUGr8vuU-", vec![rel.clone()])
            .with_recording(rec)
            .with_release(rel)
            .with_release_group(release_group(rg_id, "RG"));
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Infer),
            discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                DiscId::parse("XzPS7vW.HPHsYemQh0HBUGr8vuU-").expect("discid"),
            )),
            ..MediaIdentifiers::default()
        };
        let resolution =
            resolve_identity(&identifiers, &MediaFacts::default(), &fetch).await.expect("resolve");
        assert_eq!(resolution.recording.id, rec_id);
        assert_eq!(resolution.release.as_ref().map(|r| r.id.as_str()), Some(rel_id));
        assert_eq!(resolution.release_group.as_ref().map(|rg| rg.id.as_str()), Some(rg_id));
    }

    #[tokio::test]
    async fn required_release_resolves_via_discid_without_acoustid() {
        let rec_id = "11111111-1111-1111-1111-111111111111";
        let rel_id = "22222222-2222-2222-2222-222222222222";
        let rg_id = "33333333-3333-3333-3333-333333333333";
        let track_id = "44444444-4444-4444-4444-444444444444";
        let discid = "XzPS7vW.HPHsYemQh0HBUGr8vuU-";
        let mut rel = release_with_media(rel_id, "Release", rec_id, track_id);
        rel.release_group = Some(release_group(rg_id, "RG"));
        let fetch = FakeFetch::default()
            .with_discid(discid, vec![rel.clone()])
            .with_recording(recording_with_releases(
                rec_id,
                "Rec",
                vec![release(rel_id, "Release")],
            ))
            .with_release(rel)
            .with_release_group(release_group(rg_id, "RG"));
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Infer),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
            discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                DiscId::parse(discid).expect("discid"),
            )),
            ..MediaIdentifiers::default()
        };

        let resolution =
            resolve_identity(&identifiers, &MediaFacts::default(), &fetch).await.expect("resolve");

        assert_eq!(resolution.release.as_ref().map(|r| r.id.as_str()), Some(rel_id));
        let calls = fetch.calls.lock().unwrap().clone();
        assert!(
            !calls.iter().any(|call| call == "acoustid"),
            "discid must satisfy the required release before AcoustID: {calls:?}"
        );
    }

    #[tokio::test]
    async fn acoustid_hint_does_not_overwrite_explicit_identifier() {
        let (rec_id, rec_hint, rel_hint, _track) = ids();
        let fetch = FakeFetch::default().with_acoustid(AcoustIdHint {
            recording_mbid: Some(rec_hint.clone()),
            release_mbid: Some(rel_hint.clone()),
        });
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(&rec_id)),
            ),
            ..MediaIdentifiers::default()
        };
        let mut state = ResolutionState::default();
        apply_explicit_identifiers(&identifiers, &mut state);

        apply_acoustid(&identifiers, &fetch, &mut state)
            .await
            .expect("an AcoustID hint must not conflict with an explicit identifier");

        assert_eq!(
            state.recording_mbid.as_ref().map(|field| field.value.as_str()),
            Some(rec_id.as_str()),
            "explicit recording must win over the AcoustID hint"
        );
        assert_eq!(
            state.release_mbid.as_ref().map(|field| field.value.as_str()),
            Some(rel_hint.as_str()),
            "an unresolvable release hint may still fill the field"
        );
    }

    #[tokio::test]
    async fn acoustid_hint_does_not_overwrite_inferred_identifier() {
        let (rec_id, rec_hint, _rel_hint, _track) = ids();
        let fetch = FakeFetch::default()
            .with_acoustid(AcoustIdHint { recording_mbid: Some(rec_hint), release_mbid: None });
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Infer),
            ..MediaIdentifiers::default()
        };
        let mut state = ResolutionState {
            recording_mbid: Some(FieldSource::new(rec_id.clone(), LadderLevel::DiscId)),
            ..ResolutionState::default()
        };

        apply_acoustid(&identifiers, &fetch, &mut state)
            .await
            .expect("an AcoustID hint must not conflict with an already-resolved identifier");

        assert_eq!(
            state.recording_mbid.as_ref().map(|field| field.value.as_str()),
            Some(rec_id.as_str()),
            "an inferred recording must win over a disagreeing AcoustID hint"
        );
    }

    #[tokio::test]
    async fn iswc_multiple_recordings_prefer_recording_on_chosen_release() {
        let rec_a = "11111111-1111-1111-1111-111111111111";
        let rec_b = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
        let rel_chosen = "22222222-2222-2222-2222-222222222222";
        let rel_other = "33333333-3333-3333-3333-333333333333";
        let rg_id = "44444444-4444-4444-4444-444444444444";
        let track_id = "55555555-5555-5555-5555-555555555555";

        let mut rel = release_with_media(rel_chosen, "Chosen", rec_a, track_id);
        rel.release_group = Some(release_group(rg_id, "RG"));
        let rec_a_sparse =
            recording_with_releases(rec_a, "Rec A", vec![release(rel_chosen, "Chosen")]);
        let rec_b_sparse =
            recording_with_releases(rec_b, "Rec B", vec![release(rel_other, "Other")]);
        let rec_a_full =
            recording_with_releases(rec_a, "Rec A", vec![release(rel_chosen, "Chosen")]);

        let fetch = FakeFetch::default()
            .with_iswc("T-034.524.680-1", vec![rec_b_sparse, rec_a_sparse])
            .with_recording(rec_a_full)
            .with_release(rel)
            .with_release_group(release_group(rg_id, "RG"));

        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Infer),
            iswc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(
                Iswc::parse("T-034.524.680-1").expect("iswc"),
            )),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(ReleaseChoice::Explicit(
                mbid(rel_chosen),
            )),
            ..MediaIdentifiers::default()
        };
        let resolution =
            resolve_identity(&identifiers, &MediaFacts::default(), &fetch).await.expect("resolve");
        assert_eq!(resolution.recording.id, rec_a);
        assert_eq!(resolution.release.as_ref().map(|r| r.id.as_str()), Some(rel_chosen));
        let warn = resolution
            .diagnostics
            .iter()
            .find(|d| d.is_warn() && d.message().contains("iswc"))
            .expect("iswc ambiguity warning");
        assert!(warn.message().contains(rec_b), "{}", warn.message());
        assert!(warn.message().contains(rec_a), "{}", warn.message());
    }

    #[tokio::test]
    async fn no_identifiers_default_intents_autodetects_via_acoustid() {
        let (rec_id, rel_id, rg_id, track_id) = ids();
        let mut rel = release_with_media(&rel_id, "Release", &rec_id, &track_id);
        rel.release_group = Some(release_group(&rg_id, "RG"));
        let rec = recording_with_releases(&rec_id, "Recording", vec![release(&rel_id, "Release")]);
        let fetch = FakeFetch::default()
            .with_recording(rec)
            .with_release(rel)
            .with_release_group(release_group(&rg_id, "RG"))
            .with_acoustid(AcoustIdHint {
                recording_mbid: Some(rec_id.clone()),
                release_mbid: Some(rel_id.clone()),
            });

        let resolution =
            resolve_identity(&MediaIdentifiers::default(), &MediaFacts::default(), &fetch)
                .await
                .expect("resolve");
        assert_eq!(resolution.recording.id, rec_id);
        assert_eq!(resolution.release.as_ref().map(|r| r.id.as_str()), Some(rel_id.as_str()));
        let calls = fetch.calls.lock().unwrap().clone();
        assert!(calls.iter().any(|c| c == "acoustid"), "acoustid must be called: {calls:?}");
    }

    #[tokio::test]
    async fn none_everywhere_resolves_without_musicbrainz_and_without_acoustid_key() {
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            musicbrainz_track_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            iswc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
        };
        let fetch = FakeFetch::default();
        let err = resolve_identity(&identifiers, &MediaFacts::default(), &fetch)
            .await
            .expect_err("must fail - no identity to resolve");
        let msg = format!("{err:#}");
        assert!(msg.contains("all identifiers are set to 'none'"), "{msg}");
        let calls = fetch.calls.lock().unwrap().clone();
        assert!(calls.is_empty(), "no fetch calls should happen: {calls:?}");
    }

    #[tokio::test]
    async fn infer_everywhere_never_calls_acoustid_seam() {
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Infer),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Infer),
            musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Infer,
            ),
            musicbrainz_track_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Infer),
            isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            discid: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
            iswc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::None),
        };
        let fetch = FakeFetch::default(); // no acoustid seeded
        let err = resolve_identity(&identifiers, &MediaFacts::default(), &fetch)
            .await
            .expect_err("cannot resolve without acoustid/id but must not call acoustid");
        let msg = format!("{err:#}");
        assert!(!msg.contains("missing fake acoustid"), "acoustid seam must not be called: {msg}");
        let calls = fetch.calls.lock().unwrap().clone();
        assert!(!calls.iter().any(|c| c == "acoustid"), "acoustid must not be called: {calls:?}");
    }

    #[tokio::test]
    async fn required_field_the_ladder_cannot_fill_fails_naming_it() {
        // release_group_id required, but only recording is resolvable via acoustid and
        // release has no release_group; no rg fetch possible.
        let (rec_id, rel_id, _rg_id, track_id) = ids();
        let rel = release_with_media(&rel_id, "Release", &rec_id, &track_id); // no release_group
        let rec = recording_with_releases(&rec_id, "Recording", vec![release(&rel_id, "Release")]);
        let fetch = FakeFetch::default().with_recording(rec).with_release(rel).with_acoustid(
            AcoustIdHint {
                recording_mbid: Some(rec_id.clone()),
                release_mbid: Some(rel_id.clone()),
            },
        );
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Required),
            musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Required,
            ),
            ..MediaIdentifiers::default()
        };
        let err = resolve_identity(&identifiers, &MediaFacts::default(), &fetch)
            .await
            .expect_err("must fail");
        let msg = format!("{err:#}");
        assert!(msg.contains("musicbrainz_release_group_id"), "{msg}");
    }

    #[tokio::test]
    async fn required_unresolved_after_acoustid_fails() {
        // recording required, acoustid returns nothing useful
        let fetch = FakeFetch::default()
            .with_acoustid(AcoustIdHint { recording_mbid: None, release_mbid: None });
        let identifiers = MediaIdentifiers::default(); // recording required by default
        let err = resolve_identity(&identifiers, &MediaFacts::default(), &fetch)
            .await
            .expect_err("must fail");
        let msg = format!("{err:#}");
        assert!(msg.contains("musicbrainz_recording_id"), "{msg}");
        let calls = fetch.calls.lock().unwrap().clone();
        assert!(
            calls.iter().any(|c| c == "acoustid"),
            "acoustid should have been attempted: {calls:?}"
        );
    }

    #[tokio::test]
    async fn conflicting_sources_still_raise_ladder_conflict_error() {
        // ISRC resolves recording A, but explicit recording is B.
        let rec_a = "11111111-1111-1111-1111-111111111111";
        let rec_b = "22222222-2222-2222-2222-222222222222";
        let isrc = Isrc::parse("USRB10603629").expect("isrc");
        let fetch = FakeFetch::default()
            .with_isrc(isrc.as_str(), vec![recording(rec_a, "A")])
            .with_recording(recording_with_releases(rec_b, "B", vec![]));
        let identifiers = MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                IdentifierIntent::Explicit(mbid(rec_b)),
            ),
            isrc: mediapm_utils::Value::Raw::Stated(IdentifierIntent::Explicit(isrc)),
            ..MediaIdentifiers::default()
        };
        let err = resolve_identity(&identifiers, &MediaFacts::default(), &fetch)
            .await
            .expect_err("must fail");
        let msg = format!("{err:#}");
        assert!(msg.contains("conflicting"), "{msg}");
        assert!(msg.contains("recording"), "{msg}");
    }
}

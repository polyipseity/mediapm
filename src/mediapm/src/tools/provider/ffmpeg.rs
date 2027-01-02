//! Provider source definitions for `ffmpeg`.
//!
//! Windows and Linux come from FFmpeg-Builds/FFmpeg-Builds (up to four URL
//! candidates each, tried in order): the resolved autobuild tag's plain and
//! `-shared` assets, then the two `releases/latest/download` aliases. The plain
//! build is the runnable one; the `-shared` flavor is a link-time artifact kept
//! only as a fallback. macOS is a per-architecture chain: the martin-riedl.de
//! `snapshot` permalink (primary), that site's `release` permalink, then the
//! newest jellyfin-ffmpeg archive. `aarch64` and `x86_64` are two sources on
//! one OS label, so the sync layer keys their payloads `macos/{arch}/…`. The
//! permalinks carry the site's arch vocabulary (`arm64`/`amd64`), which is
//! not ours, and the jellyfin archive is resolved on every metadata-cache
//! miss rather than pinned, because that repository retires a build line by
//! deleting its artifacts.
//!
//! Both moving-target families declare the build they resolved as their
//! content-cache identity. A martin-riedl permalink redirects to whichever
//! build the site serves when it is fetched, so those sources carry the
//! resolved macOS leg — but only while the URL is a permalink, since a pinned
//! `Exact` build addresses its own versioned download. The Windows and Linux
//! legs name the autobuild tag's assets first and its `releases/latest/download`
//! aliases after them, and both shapes declare the tag: a tag URL carries it in
//! the path, while an alias serves a fixed path whose asset is replaced when
//! upstream rotates. A rotated build is then a cache miss instead of the
//! previous build's payload being re-served — and its last-use clock
//! refreshed — on every sync under the new build's name.
//!
//! The conductor fetch layer verifies each downloaded candidate against the
//! serving endpoint's `.sha256` sibling when one is published, so a corrupt
//! or stale chain member fails over to the next automatically.
//!
//! Canonical version: composite of `autobuild-{tag}` from `FFmpeg-Builds` and the
//! macOS leg actually fetched — the martin-riedl build id
//! (`{unixtime}_{buildid}`, e.g. `1759500000_N-127260-g7bc3576910`) when
//! the primary served, the jellyfin-ffmpeg version (e.g. `8.1.3-1`) when
//! the fallback did — e.g.
//! "autobuild-2026-07-22-13-36+1759500000_N-127260-g7bc3576910". The
//! resolve-time leg is corrected after fetch by
//! [`super::canonical_version_after_fetch`], which re-parses the leg from
//! the URL that actually served the bytes.
//!
//! Resolved provenance fields: `resolved_tag` is the `FFmpeg-Builds` `autobuild-*` tag;
//! `resolved_version` and `resolved_vcs_hash` are always `None` — WHY: the
//! artifact set mixes `FFmpeg-Builds` autobuilds, martin-riedl snapshots, and
//! jellyfin-ffmpeg builds, so no single version or VCS hash identifies it;
//! deref'ing an `FFmpeg-Builds` build tag yields the build-script repo commit (not the
//! upstream ffmpeg source commit), a martin-riedl build id embeds an
//! ffmpeg-source git-describe but does not identify the whole set, and the
//! jellyfin fork's version carries no upstream git provenance at all.
//! Resolvable != meaningful.

use std::collections::BTreeMap;

use mediapm_conductor::tools::provider::{
    ArchiveLayout, ExecutableName, ResolvedSource, ResolvedToolFetch, SourceProducer, VersionSpec,
    VersionSpecFields,
};

/// Extraction policy for the FFmpeg-Builds archives (Windows and Linux).
///
/// Observed shape: one wrapper directory named after the asset
/// (`ffmpeg-master-latest-win64-gpl/`), holding `bin/ffmpeg.exe` on Windows or
/// `bin/ffmpeg` on Linux beside `LICENSE.txt`, `doc/` and `presets/`.
/// Verified against the win64 zip's central directory (48 entries, every one
/// under that root) and the leading members of the linux64 `tar.xz` (root
/// directory, `LICENSE.txt`, `bin/`, `bin/ffmpeg`). One component is stripped,
/// so the payload is rooted at `bin/`. The executable is already named
/// `ffmpeg` (or `ffmpeg.exe`), so the upstream name is kept.
///
/// A `-shared` build is a best-effort fallback: its versioned libraries are
/// reached only through links, and a stripped payload drops every link entry
/// (with a warning) instead of materializing it. The real library files and
/// the executable still land, so the payload stays usable, but a consumer that
/// opens a library by its soname link may not find it. A skipped entry is
/// never an error: the plain build is preferred, and the shared one is only
/// what a chain with no plain asset can serve.
pub(crate) const FFMPEG_BUILDS_LAYOUT: ArchiveLayout =
    ArchiveLayout { strip_components: 1, executable: ExecutableName::Upstream };

/// Extraction policy for the macOS archives (martin-riedl and jellyfin).
///
/// Observed shape: flat, with no wrapper directory. A martin-riedl zip holds a
/// single member literally named `ffmpeg`, and a jellyfin `tar.xz` holds
/// `ffmpeg` and `ffprobe` at its root. Nothing is stripped; the executable is
/// already named `ffmpeg`, so the upstream name is kept.
pub(crate) const MACOS_LAYOUT: ArchiveLayout =
    ArchiveLayout { strip_components: 0, executable: ExecutableName::Upstream };

use super::MetadataCacheTracker;

/// Production martin-riedl.de base URL.
const MARTIN_RIEDL_BASE_DEFAULT: &str = "https://ffmpeg.martin-riedl.de";

/// Production repo.jellyfin.org base URL.
const JELLYFIN_BASE_DEFAULT: &str = "https://repo.jellyfin.org";

/// Environment variable overriding the martin-riedl.de base URL.
///
/// A test points it at a local `wiremock` server.
const MARTIN_RIEDL_BASE_ENV: &str = "MEDIAPM_MARTIN_RIEDL_BASE";

/// Environment variable overriding the repo.jellyfin.org base URL.
///
/// Same rule as [`MARTIN_RIEDL_BASE_ENV`].
const JELLYFIN_BASE_ENV: &str = "MEDIAPM_JELLYFIN_BASE";

/// macOS architectures the martin-riedl primary and jellyfin fallback both
/// publish. Both land in the content map (`macos/{arch}/…` keys) and the
/// host-arch one drives the os-keyed executable path.
const MACOS_ARCHES: [&str; 2] = ["aarch64", "x86_64"];

/// One canonical architecture and the two labels jellyfin's repository uses
/// for it: the directory archives live under and the pointer-file token that
/// names the archive.
struct JellyfinArchLabels {
    /// Our canonical label — the content-map and `os_exec_paths` vocabulary.
    canonical: &'static str,
    /// The repository directory holding this architecture's archives.
    dir: &'static str,
    /// The `*-gpl.txt` pointer-file token naming this architecture's archive.
    file: &'static str,
}

/// The jellyfin repository's labels for the two macOS architectures.
const JELLYFIN_MACOS_ARCH_LABELS: [JellyfinArchLabels; 2] = [
    JellyfinArchLabels { canonical: "aarch64", dir: "arm64", file: "macarm64" },
    JellyfinArchLabels { canonical: "x86_64", dir: "x86_64", file: "mac64" },
];

/// Returns the martin-riedl base URL.
///
/// In a debug build the value is the `MEDIAPM_MARTIN_RIEDL_BASE` override
/// when set, read per call (never cached in a `OnceLock`) so per-test
/// `wiremock` servers can each take a turn under the process env lock,
/// mirroring [`github_api_base`](super::github_api_base). A release build
/// ignores the variable (`cfg!(debug_assertions)` is false), so the
/// environment cannot redirect a shipped binary.
///
/// `pub(super)` rather than private because the provider's metadata seeds key
/// the cache by these URLs: a seed that named the production host would miss
/// under a redirected seam, so it has to read the same base the resolve does.
pub(super) fn martin_riedl_base() -> String {
    if cfg!(debug_assertions) {
        std::env::var(MARTIN_RIEDL_BASE_ENV)
            .unwrap_or_else(|_| MARTIN_RIEDL_BASE_DEFAULT.to_string())
    } else {
        MARTIN_RIEDL_BASE_DEFAULT.to_string()
    }
}

/// Returns the jellyfin base URL.
///
/// Same profile rule as [`martin_riedl_base`], over `MEDIAPM_JELLYFIN_BASE`
/// and [`JELLYFIN_BASE_DEFAULT`], and the same `pub(super)` rule for the
/// metadata seeds.
pub(super) fn jellyfin_base() -> String {
    if cfg!(debug_assertions) {
        std::env::var(JELLYFIN_BASE_ENV).unwrap_or_else(|_| JELLYFIN_BASE_DEFAULT.to_string())
    } else {
        JELLYFIN_BASE_DEFAULT.to_string()
    }
}

/// martin-riedl's release channel for a macOS permalink.
///
/// `Snapshot` is the rolling master build the site republishes every few
/// days; `Release` is the current tagged stable build. The macOS chain tries
/// `Snapshot` before `Release` before the jellyfin fallback, so a snapshot
/// outage does not exhaust the primary source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MartinRiedlChannel {
    /// Rolling master snapshot build.
    Snapshot,
    /// Current tagged stable release.
    Release,
}

impl MartinRiedlChannel {
    /// The path segment the site uses for this channel.
    const fn path_segment(self) -> &'static str {
        match self {
            Self::Snapshot => "snapshot",
            Self::Release => "release",
        }
    }
}

/// Maps our canonical architecture label to the one martin-riedl.de uses.
///
/// Our canonical vocabulary (`aarch64`/`x86_64`, from `std::env::consts::ARCH`)
/// drives content-map keys and `os_exec_paths`; the site labels the same two
/// targets `arm64`/`amd64`. Translating here keeps the site's vocabulary out
/// of everything downstream, so no content-addressed key depends on it.
///
/// # Panics
///
/// Panics on an arch outside [`MACOS_ARCHES`]: the value comes from our own
/// fixed set, so anything else is a programming error, not user input.
fn martin_riedl_arch_label(arch: &str) -> &'static str {
    match arch {
        "aarch64" => "arm64",
        "x86_64" => "amd64",
        other => panic!("unsupported canonical arch for a martin-riedl URL: {other}"),
    }
}

/// Builds the martin-riedl "latest" permalink for one macOS architecture and
/// release channel.
///
/// The permalink always serves the current build for its channel: the
/// resolve-phase probe reads its redirect target, and the fetch phase
/// downloads through it. The architecture is translated by
/// [`martin_riedl_arch_label`].
fn martin_riedl_permalink(arch: &str, channel: MartinRiedlChannel) -> String {
    format!(
        "{}/redirect/latest/macos/{}/{}/ffmpeg.zip",
        martin_riedl_base(),
        martin_riedl_arch_label(arch),
        channel.path_segment(),
    )
}

/// Builds the martin-riedl versioned download URL for one architecture and
/// build id. The build id is the full `{unixtime}_{buildid}` path segment
/// parsed from a permalink redirect target by [`martin_riedl_build_id_from_url`].
/// The architecture is translated by [`martin_riedl_arch_label`].
fn martin_riedl_download_url(arch: &str, build_id: &str) -> String {
    format!(
        "{}/download/macos/{}/{build_id}/ffmpeg.zip",
        martin_riedl_base(),
        martin_riedl_arch_label(arch),
    )
}

/// The jellyfin-ffmpeg macOS fallback archives the repository currently
/// publishes.
///
/// Resolved rather than pinned: the repository retires a build line by
/// deleting its artifacts — the reason a version constant rots into a `410
/// Gone` — so the version comes from the repository and the canonical leg is
/// derived from whatever the fetch actually served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct JellyfinMacosFallback {
    /// The version published in the newest `latest-{N}.x` line (e.g. `8.1.3-1`).
    pub(crate) version: String,
    /// Canonical architecture label -> the archive URL the pointer file names.
    pub(crate) urls: BTreeMap<String, String>,
}

/// The jellyfin macOS directory index URL.
fn jellyfin_macos_index_url() -> String {
    format!("{}/files/ffmpeg/macos/", jellyfin_base())
}

/// The `*-gpl.txt` pointer-file URL for one architecture in one build line.
fn jellyfin_macos_pointer_url(labels: &JellyfinArchLabels, line: &str) -> String {
    format!("{}/files/ffmpeg/macos/{line}/{}/{}-gpl.txt", jellyfin_base(), labels.dir, labels.file)
}

/// The archive URL for one architecture in one build line.
fn jellyfin_macos_archive_url(labels: &JellyfinArchLabels, line: &str, filename: &str) -> String {
    format!("{}/files/ffmpeg/macos/{line}/{}/{filename}", jellyfin_base(), labels.dir)
}

/// Picks the highest `latest-{N}.x` line named in the jellyfin macOS index.
///
/// The index is an nginx `<pre>` listing. The comparison is numeric, not
/// textual, because `latest-10.x` sorts before `latest-9.x` as text. Returns
/// `None` when the listing names no such line.
fn newest_jellyfin_major_line(index_html: &str) -> Option<String> {
    index_html
        .split("href=\"latest-")
        .skip(1)
        .filter_map(|rest| rest.split(".x/\"").next())
        .filter_map(|digits| digits.parse::<u32>().ok())
        .max()
        .map(|major| format!("latest-{major}.x"))
}

/// Reads the archive filename out of a `*-gpl.txt` pointer file.
///
/// The repository writes the exact archive name on its own line. The shape is
/// re-checked here so a reorganized pointer file degrades to "no fallback"
/// rather than producing a URL for something that is not a jellyfin archive.
fn jellyfin_pointer_filename(body: &str, file_label: &str) -> Option<String> {
    let name = body.trim();
    let suffix = format!("_portable_{file_label}-gpl.tar.xz");
    (name.starts_with("jellyfin-ffmpeg_") && name.ends_with(&suffix)).then(|| name.to_string())
}

/// Fetches a small text resource, preferring the metadata cache.
///
/// Returns the body and whether it came from the cache. A transport failure,
/// non-success status, or unreadable body yields `None` with a
/// `tracing::warn!` naming the URL: the caller degrades to a shorter macOS
/// chain rather than failing the resolve.
///
/// # HTTP client policy
///
/// Uses the process-wide shared client from
/// [`shared_http_client`](mediapm_conductor::http::client::shared_http_client).
/// Connection pooling, TLS reuse, and DNS caching are managed centrally.
/// Do NOT create a [`reqwest::Client`] locally — always use the shared instance.
async fn fetch_text(
    metadata_cache: Option<&MetadataCacheTracker<'_>>,
    url: &str,
) -> (Option<String>, bool) {
    let resolved = super::cached_or_fetch(
        metadata_cache,
        url,
        |bytes| String::from_utf8(bytes.to_vec()).ok(),
        async {
            let Ok(client) = mediapm_conductor::http::client::shared_http_client() else {
                tracing::warn!("HTTP client unavailable while reading {url}");
                return Err("the HTTP client is unavailable".to_string());
            };
            match mediapm_conductor::http::client::send_gated(client, client.get(url)).await {
                Ok(response) if response.status().is_success() => match response.text().await {
                    Ok(text) => {
                        if let Some(cache) = metadata_cache {
                            cache.store_bytes(url, text.as_bytes()).await;
                        }
                        Ok(text)
                    }
                    Err(e) => {
                        tracing::warn!("could not read the body of {url}: {e}");
                        Err(format!("could not read the body of {url}: {e}"))
                    }
                },
                Ok(response) => {
                    tracing::warn!("{url} answered GET with {}", response.status());
                    Err(format!("{url} answered GET with {}", response.status()))
                }
                Err(e) => {
                    tracing::warn!("could not reach {url}: {e}");
                    Err(format!("could not reach {url}: {e}"))
                }
            }
        },
    )
    .await;
    match resolved {
        Ok((text, cached)) => (Some(text), cached),
        Err(_) => (None, false),
    }
}

/// Resolves the newest jellyfin-ffmpeg macOS release from the repository.
///
/// Reads, all through the metadata cache (1-day, creation-time — never
/// `touch`ed, which would extend the freshness window): the macOS directory
/// index, which names the highest `latest-{N}.x` line, then that line's
/// per-architecture `*-gpl.txt` pointer files, which name the archives exactly.
///
/// The index read completes before the pointer reads because the line name
/// comes from the index. The two pointer reads then issue concurrently; their
/// results are evaluated in [`JELLYFIN_MACOS_ARCH_LABELS`] order so the
/// degradation warning, version selection, and URL map stay deterministic.
///
/// Returns the fallback plus whether every read was served from the metadata
/// cache, or `None` when the repository is unreadable or a pointer file does
/// not name a well-formed archive. `None` is not an error: the martin-riedl
/// permalinks remain the macOS chain, so a sync the primary can serve still
/// succeeds without a fallback.
///
/// # HTTP client policy
///
/// Uses the process-wide shared client from
/// [`shared_http_client`](mediapm_conductor::http::client::shared_http_client).
/// Connection pooling, TLS reuse, and DNS caching are managed centrally.
/// Do NOT create a [`reqwest::Client`] locally — always use the shared instance.
pub(crate) async fn resolve_jellyfin_macos_fallback(
    metadata_cache: Option<&MetadataCacheTracker<'_>>,
) -> (Option<JellyfinMacosFallback>, bool) {
    let (index, index_cached) = fetch_text(metadata_cache, &jellyfin_macos_index_url()).await;
    let Some(line) = index.as_deref().and_then(newest_jellyfin_major_line) else {
        tracing::warn!(
            "the jellyfin macOS index named no build line; the macOS chain keeps only the \
             martin-riedl permalinks"
        );
        return (None, false);
    };

    let [arm_labels, x86_labels] = JELLYFIN_MACOS_ARCH_LABELS;
    let arm_pointer_url = jellyfin_macos_pointer_url(&arm_labels, &line);
    let x86_pointer_url = jellyfin_macos_pointer_url(&x86_labels, &line);
    let ((arm_body, arm_cached), (x86_body, x86_cached)) = tokio::join!(
        fetch_text(metadata_cache, &arm_pointer_url),
        fetch_text(metadata_cache, &x86_pointer_url),
    );
    let all_cached = index_cached && arm_cached && x86_cached;

    let mut version: Option<String> = None;
    let mut urls = BTreeMap::new();
    for (labels, pointer_url, body) in [
        (&arm_labels, &arm_pointer_url, arm_body.as_deref()),
        (&x86_labels, &x86_pointer_url, x86_body.as_deref()),
    ] {
        let Some(filename) = body.and_then(|body| jellyfin_pointer_filename(body, labels.file))
        else {
            tracing::warn!(
                "the jellyfin pointer file {pointer_url} named no macOS archive; the macOS \
                 chain keeps only the martin-riedl permalinks"
            );
            return (None, false);
        };
        if version.is_none() {
            version = jellyfin_version_from_archive_name(&filename);
        }
        urls.insert(
            labels.canonical.to_string(),
            jellyfin_macos_archive_url(labels, &line, &filename),
        );
    }

    let Some(version) = version else {
        tracing::warn!(
            "the jellyfin macOS archive name carried no version; the macOS chain keeps only \
             the martin-riedl permalinks"
        );
        return (None, false);
    };
    (Some(JellyfinMacosFallback { version, urls }), all_cached)
}

/// Parses the build id from a martin-riedl versioned download URL.
///
/// The id is the full `{unixtime}_{buildid}` path segment between the
/// architecture and the archive name in `/download/macos/{arch}/{id}/…` —
/// the same segment the `Exact` path embeds when it constructs these URLs,
/// so one parse rule serves both directions. Returns `None` for permalinks
/// (no `/download/macos/` segment), foreign URLs, and shapes without an id
/// segment.
fn martin_riedl_build_id_from_url(url: &str) -> Option<String> {
    let (_, tail) = url.split_once("/download/macos/")?;
    let mut segments = tail.split('/');
    let _arch = segments.next()?;
    let build_id = segments.next()?;
    (!build_id.is_empty()).then(|| build_id.to_string())
}

/// Parses the jellyfin-ffmpeg version from an archive URL's basename.
///
/// Expects the repository's
/// `jellyfin-ffmpeg_{version}_portable_{arch}-gpl.tar.xz` shape; returns
/// `None` for any other shape (including martin-riedl URLs, whose `ffmpeg.zip`
/// basename carries no version).
fn jellyfin_version_from_archive_name(url: &str) -> Option<String> {
    let basename = url.rsplit('/').next()?;
    let tail = basename.strip_prefix("jellyfin-ffmpeg_")?;
    let (version, _) = tail.split_once("_portable_")?;
    (!version.is_empty()).then(|| version.to_string())
}

/// Derives the macOS canonical-version leg from the URL that actually served
/// the fetch: the martin-riedl build id for a `/download/macos/…` URL, the
/// jellyfin-ffmpeg version for a portable archive URL.
///
/// Returns `None` when neither shape parses (e.g. a permalink cache hit whose
/// redirect target was never observed), leaving the canonical version alone.
pub(crate) fn macos_leg_from_url(url: &str) -> Option<String> {
    martin_riedl_build_id_from_url(url).or_else(|| jellyfin_version_from_archive_name(url))
}

/// Resolves the latest `autobuild-*` tag for FFmpeg-Builds/FFmpeg-Builds.
///
/// FFmpeg-Builds' `/releases/latest` endpoint returns `"tag_name":"latest"`, which
/// is useless. This function lists recent releases and picks the first
/// `autobuild-*` tag.
///
/// Returns `(tag, metadata_cached)` where `metadata_cached` is `true` when
/// the result was served from the metadata cache.
pub(crate) async fn resolve_autobuild_tag(
    metadata_cache: Option<&MetadataCacheTracker<'_>>,
    token: Option<&super::GitHubAuth<'_>>,
) -> Result<(String, bool), mediapm_conductor::ConductorError> {
    super::resolve_latest_autobuild_tag("FFmpeg-Builds", "FFmpeg-Builds", metadata_cache, token)
        .await
}

/// Resolves the asset names the resolved autobuild tag publishes.
///
/// Returns `(names, metadata_cached)`. A release document that cannot be read
/// degrades to an empty list with a warning naming the tag and the cause: the
/// `latest/download` aliases still form a usable Windows and Linux chain, so a
/// missing asset list shortens the chain instead of failing the resolve. The
/// Windows and Linux legs then hold the two aliases and nothing else.
pub(crate) async fn resolve_autobuild_assets(
    autobuild_tag: &str,
    metadata_cache: Option<&MetadataCacheTracker<'_>>,
    token: Option<&super::GitHubAuth<'_>>,
) -> (Vec<String>, bool) {
    match super::resolve_release_asset_names(
        "FFmpeg-Builds",
        "FFmpeg-Builds",
        autobuild_tag,
        metadata_cache,
        token,
    )
    .await
    {
        Ok(resolved) => resolved,
        Err(error) => {
            tracing::warn!(
                "cannot read the FFmpeg-Builds asset list for {autobuild_tag}: {error}; the \
                 Windows and Linux legs fall back to the latest/download aliases"
            );
            (Vec::new(), false)
        }
    }
}

/// Selects one tag asset by its platform token, container suffix, and build
/// flavor.
///
/// A name qualifies when it contains `token`, ends with `suffix`, and carries
/// the `-shared` marker exactly when `shared` is true. The marker is matched in
/// both directions because the two flavors of one platform share a token and a
/// suffix, so only the marker separates a shared build from a static one.
fn select_tag_asset<'a>(
    assets: &'a [String],
    token: &str,
    suffix: &str,
    shared: bool,
) -> Option<&'a str> {
    assets.iter().map(String::as_str).find(|name| {
        name.contains(token) && name.ends_with(suffix) && name.contains("-shared") == shared
    })
}

/// Builds one platform leg's candidate URLs for a resolved autobuild tag.
///
/// The tag's own assets come first, plain build before `-shared`, because the
/// plain build is the one that runs: a single self-contained binary. The
/// `-shared` flavor is a link-time artifact (libraries plus `libavcodec.so`
/// shortcuts), kept only as a fallback. The two `releases/latest/download`
/// aliases trail in the same order, which is why an empty `assets` list still
/// yields a usable leg rather than an empty one.
///
/// The alias names are fixed upstream, so they are built from the same token
/// and suffix the tag selection reads rather than from the resolved list: an
/// alias must stay addressable when the list is empty or when a tag asset has
/// been renamed.
fn leg_urls(autobuild_tag: &str, assets: &[String], token: &str, suffix: &str) -> Vec<String> {
    let mut urls = Vec::new();
    for shared in [false, true] {
        if let Some(name) = select_tag_asset(assets, token, suffix, shared) {
            urls.push(super::github_release_asset_url(
                "FFmpeg-Builds",
                "FFmpeg-Builds",
                autobuild_tag,
                name,
            ));
        }
    }
    for shared in [false, true] {
        let flavor = if shared { "-shared" } else { "" };
        urls.push(format!(
            "{}/FFmpeg-Builds/FFmpeg-Builds/releases/latest/download/\
             ffmpeg-master-latest-{token}{flavor}{suffix}",
            super::github_download_base()
        ));
    }
    urls
}

/// Advisory macOS leg recorded when neither the martin-riedl probe nor the
/// jellyfin index identified a version.
///
/// The value never survives a successful fetch:
/// [`super::canonical_version_after_fetch`] replaces the leg with the build id
/// or version parsed from the URL that actually served the macOS bytes, so it
/// only labels a resolve that could not identify anything.
const UNRESOLVED_MACOS_LEG: &str = "unresolved";

/// Resolves the macOS canonical leg: the martin-riedl build id behind the
/// `aarch64` snapshot permalink, or `jellyfin_fallback_version` when the probe
/// fails.
///
/// The probe is a `GET` carrying a one-byte `Range` header through the
/// redirect-following shared client, so the final URL after all hops is what
/// gets parsed and the zip body is never read. `HEAD` is not an option:
/// martin-riedl answers it with 404 and serves only `GET`. The parsed id is
/// cached (keyed by the permalink URL, the same URL the fetch phase caches its
/// bytes under). A failed probe is not an error: the resolve-time leg is
/// advisory — the chain still holds both candidates, and
/// [`super::canonical_version_after_fetch`] rewrites the composite from the URL
/// that actually served the fetch.
///
/// Only the `aarch64` permalink is probed: martin-riedl publishes one build
/// id for both architectures, so a second probe would double the metadata
/// traffic for no information.
///
/// `jellyfin_fallback_version` is whatever
/// [`resolve_jellyfin_macos_fallback`] found, so an unidentified probe still
/// records the version the fallback chain would serve.
///
/// Returns `(leg, metadata_cached)`.
///
/// # HTTP client policy
///
/// Uses the process-wide shared client from
/// [`shared_http_client`](mediapm_conductor::http::client::shared_http_client).
/// Connection pooling, TLS reuse, and DNS caching are managed centrally.
/// Do NOT create a [`reqwest::Client`] locally — always use the shared instance.
pub(crate) async fn resolve_macos_leg(
    metadata_cache: Option<&MetadataCacheTracker<'_>>,
    jellyfin_fallback_version: Option<&str>,
) -> (String, bool) {
    let permalink = martin_riedl_permalink("aarch64", MartinRiedlChannel::Snapshot);

    // Cache lookup, keyed by the permalink the fetch phase caches under. A
    // fresh entry is the answer; a stale one is only the fallback for a
    // failed probe.
    let resolved = super::cached_or_fetch(
        metadata_cache,
        &permalink,
        |bytes| {
            let build_id = String::from_utf8(bytes.to_vec()).ok()?;
            (!build_id.is_empty()).then_some(build_id)
        },
        async {
            match probe_macos_build_id(&permalink).await {
                Some(build_id) => {
                    if let Some(cache) = metadata_cache {
                        cache.store_bytes(&permalink, build_id.as_bytes()).await;
                    }
                    Ok(build_id)
                }
                None => Err("the macOS build-id probe failed".to_string()),
            }
        },
    )
    .await;

    if let Ok((build_id, metadata_cached)) = resolved {
        (build_id, metadata_cached)
    } else {
        // Advisory-only degradation: a failed probe records the jellyfin
        // fallback version as the macOS leg rather than failing the resolve.
        // The fetch-phase rewrite (`canonical_version_after_fetch`) is what
        // corrects this to the real build id once the payload is served.
        //
        // That correction is one-way, so a degraded leg has to stay rare: the
        // stored composite carries the fetch-observed leg while the next
        // resolve derives this one again, so for as long as the two disagree
        // the tool re-provisions — and drags its same-step dependents with it —
        // instead of skipping. This is exactly why the probe below walks the
        // same method the fetch walks: against martin-riedl a `HEAD` probe
        // failed every single time, so the two legs never agreed.
        tracing::warn!(
            "martin-riedl permalink probe failed; the macOS canonical leg records the \
             resolved jellyfin version, and this tool will not skip until the probe succeeds"
        );
        (jellyfin_fallback_version.unwrap_or(UNRESOLVED_MACOS_LEG).to_string(), false)
    }
}

/// Probes the martin-riedl permalink and parses the build id out of the
/// final redirect target.
///
/// The probe walks the same method the fetch walks — `GET` — because
/// martin-riedl answers `HEAD` with 404 and serves only `GET`. A `HEAD` probe
/// therefore never saw the redirect target, and the leg it recorded (the
/// jellyfin fallback version) disagreed with the fetch-observed leg on every
/// run, so the tool re-provisioned instead of skipping. The `Range` header asks
/// for one byte: the payload is not what the probe is after, and the body is
/// never read.
///
/// Returns `None` on any transport failure, non-success status, or
/// unparsable target — the caller degrades to the fallback leg.
async fn probe_macos_build_id(permalink: &str) -> Option<String> {
    let client = match mediapm_conductor::http::client::shared_http_client() {
        Ok(client) => client,
        Err(e) => {
            tracing::warn!("HTTP client unavailable for martin-riedl probe: {e}");
            return None;
        }
    };
    let request = client.get(permalink).header(reqwest::header::RANGE, "bytes=0-0");
    match mediapm_conductor::http::client::send_gated(client, request).await {
        Ok(response) if response.status().is_success() => {
            let final_url = response.url().to_string();
            let build_id = martin_riedl_build_id_from_url(&final_url);
            if build_id.is_none() {
                tracing::warn!(
                    "could not parse a build id from the martin-riedl redirect target \
                     {final_url}"
                );
            }
            build_id
        }
        Ok(response) => {
            tracing::warn!(
                "martin-riedl permalink {permalink} answered the probe with {}",
                response.status()
            );
            None
        }
        Err(e) => {
            tracing::warn!("martin-riedl permalink probe failed for {permalink}: {e}");
            None
        }
    }
}

/// Returns the resolved sources for `ffmpeg`.
///
/// `target` selects the martin-riedl URLs: `Latest` (and any non-tag spec)
/// chains the snapshot permalink before the release permalink per
/// architecture; `Exact { tag }` substitutes the tag as the martin-riedl
/// build id into a versioned download URL. The tool-level dispatcher refuses
/// ffmpeg pins before ever building an `Exact` fetch (`FFmpeg-Builds` retains no
/// historical builds), so the `Exact` shape exists for direct callers and its
/// URL construction is pinned by unit tests.
///
/// `jellyfin` is the resolved macOS fallback. When it is `None` — the
/// repository was unreadable — the macOS chains keep only their martin-riedl
/// candidates rather than inventing an archive URL.
///
/// `macos_leg` is the resolved macOS build the permalink candidates address
/// (see [`resolve_macos_leg`]). The permalink URL is not an identity — it
/// redirects to whichever build the site serves when it is fetched — so each
/// macOS source records the leg as its content-cache identity, and bytes
/// cached from a permalink are only re-served while the permalink still
/// resolves to that build. [`UNRESOLVED_MACOS_LEG`] names no build and is
/// therefore not an identity. `Exact` addresses one pinned macOS build
/// directly: its versioned download URL is its own identity, so the macOS
/// sources declare no identity in that arm.
///
/// `autobuild_tag` is the resolved `FFmpeg-Builds` autobuild the Windows and
/// Linux legs address (see [`resolve_autobuild_tag`]). Both shapes those legs
/// hold declare it: a tag asset URL carries the tag in its path, and a
/// `releases/latest/download` alias is a fixed path whose asset is replaced
/// when upstream rotates. An entry is only re-served for the tag it was
/// fetched under, so a rotated build is a cache miss. The tag itself comes
/// from the metadata cache, whose 1-day creation-time TTL bounds how long an
/// upstream rotation can go unnoticed, so a cold content cache can still fetch
/// newer bytes and store them under the previous day's tag; that mismatch
/// self-heals when the tag re-resolves. `Exact` rewrites only the macOS URLs,
/// so those two legs keep the same candidates and record the tag in either
/// arm.
///
/// `autobuild_assets` is the asset-name list the tag publishes (see
/// [`resolve_autobuild_assets`]). It selects the tag-side half of each leg;
/// an empty list leaves the two `latest/download` aliases, which is what makes
/// an unreadable release document a shorter chain rather than a failure.
#[must_use]
pub(crate) fn sources(
    target: &VersionSpec,
    jellyfin: Option<&JellyfinMacosFallback>,
    macos_leg: &str,
    autobuild_tag: &str,
    autobuild_assets: &[String],
) -> ResolvedToolFetch {
    let pinned_build_id = match target {
        VersionSpec::Exact(VersionSpecFields { tag, .. }) => tag.as_deref(),
        VersionSpec::Latest => None,
    };
    // The permalink URL is not an identity — it redirects to whichever build
    // the site serves at fetch time — so the resolved leg is keyed alongside
    // it. `Exact` names one versioned download itself, and the unresolved
    // sentinel names no build at all; neither is an identity.
    let permalink_identity: Option<String> = match pinned_build_id {
        Some(_) => None,
        None => (macos_leg != UNRESOLVED_MACOS_LEG).then(|| macos_leg.to_string()),
    };
    // The tag names both shapes these legs hold: a tag asset URL carries it in
    // the path and an alias path never changes, so the tag the resolve picked
    // is what tells one build's bytes from another's either way.
    let autobuild_identity: Option<String> = Some(autobuild_tag.to_string());

    let mut sources = vec![ResolvedSource {
        os: "windows".to_string(),
        // WHY: win64 builds are x86_64-only.
        arch: "x86_64".to_string(),
        producer: SourceProducer::Fetch {
            urls: leg_urls(autobuild_tag, autobuild_assets, "win64-gpl", ".zip"),
        },
        expected_size: None,
        size_hint_bytes: Some(120_000_000),
        identity: autobuild_identity.clone(),
        layout: FFMPEG_BUILDS_LAYOUT,
    }];

    for arch in MACOS_ARCHES {
        // `Exact` addresses one pinned build directly; `Latest` walks the
        // site's two rolling channels first, so a snapshot outage still
        // leaves the release permalink as a primary. The jellyfin archive
        // trails either shape when the repository was readable.
        let mut urls = match pinned_build_id {
            Some(build_id) => vec![martin_riedl_download_url(arch, build_id)],
            None => vec![
                martin_riedl_permalink(arch, MartinRiedlChannel::Snapshot),
                martin_riedl_permalink(arch, MartinRiedlChannel::Release),
            ],
        };
        if let Some(archive) = jellyfin.and_then(|fallback| fallback.urls.get(arch)) {
            urls.push(archive.clone());
        }
        sources.push(ResolvedSource {
            os: "macos".to_string(),
            arch: arch.to_string(),
            producer: SourceProducer::Fetch { urls },
            expected_size: None,
            size_hint_bytes: Some(45_000_000),
            identity: permalink_identity.clone(),
            layout: MACOS_LAYOUT,
        });
    }

    sources.push(ResolvedSource {
        os: "linux".to_string(),
        // WHY: linux64 builds are x86_64-only.
        arch: "x86_64".to_string(),
        producer: SourceProducer::Fetch {
            urls: leg_urls(autobuild_tag, autobuild_assets, "linux64-gpl", ".tar.xz"),
        },
        expected_size: None,
        size_hint_bytes: Some(80_000_000),
        identity: autobuild_identity,
        layout: FFMPEG_BUILDS_LAYOUT,
    });

    ResolvedToolFetch { tool_id: "ffmpeg".to_string(), sources }
}

/// Tests for the ffmpeg macOS source chain and its base-URL seams.
///
/// A test that sets a seam variable runs in a debug build — the build that
/// reads the variable — and takes the process env lock while it reads. Every
/// workspace gate builds in debug.
///
/// [`sources`] reads the base-URL seams too (`martin_riedl_base`,
/// `jellyfin_base`, `github_download_base`) on every call, so each test here
/// that calls it holds [`lock_process_env`] for the whole test: the seam
/// setters in this module mutate those variables under the same lock, and an
/// unlocked reader could build a URL against one base and compare it against
/// one built against another.
///
/// [`lock_process_env`]: crate::example_isolation::lock_process_env
#[cfg(test)]
mod tests {
    use super::*;

    /// Our canonical arch labels (`aarch64`/`x86_64`) are translated to the
    /// site's vocabulary (`arm64`/`amd64`) when building martin-riedl URLs:
    /// sending the canonical label is what 404'd every macOS request.
    #[test]
    fn martin_riedl_urls_map_canonical_arch_labels() {
        let _env = crate::example_isolation::lock_process_env();
        assert_eq!(martin_riedl_arch_label("aarch64"), "arm64");
        assert_eq!(martin_riedl_arch_label("x86_64"), "amd64");
        assert_eq!(
            martin_riedl_permalink("aarch64", MartinRiedlChannel::Snapshot),
            format!("{}/redirect/latest/macos/arm64/snapshot/ffmpeg.zip", martin_riedl_base())
        );
        assert_eq!(
            martin_riedl_permalink("x86_64", MartinRiedlChannel::Release),
            format!("{}/redirect/latest/macos/amd64/release/ffmpeg.zip", martin_riedl_base())
        );
        assert_eq!(
            martin_riedl_download_url("x86_64", "1759500000_N-127260-g7bc3576910"),
            format!(
                "{}/download/macos/amd64/1759500000_N-127260-g7bc3576910/ffmpeg.zip",
                martin_riedl_base()
            )
        );
    }

    /// A martin-riedl versioned download URL parses to its full
    /// `{unixtime}_{buildid}` segment — the value the `Exact` path embeds
    /// and [`macos_leg_from_url`] re-derives from a fetch's actual URL.
    #[test]
    fn martin_riedl_build_id_parses_the_versioned_download_path() {
        let url = "https://ffmpeg.martin-riedl.de/download/macos/aarch64/1759500000_N-127260-g7bc3576910/ffmpeg.zip";
        assert_eq!(
            martin_riedl_build_id_from_url(url).as_deref(),
            Some("1759500000_N-127260-g7bc3576910"),
            "the full segment after the arch component is the build id"
        );
    }

    /// Permalinks, foreign hosts, and truncated shapes carry no build id:
    /// parsing refuses instead of inventing one.
    #[test]
    fn martin_riedl_build_id_refuses_non_download_urls() {
        assert_eq!(
            martin_riedl_build_id_from_url(
                "https://ffmpeg.martin-riedl.de/redirect/latest/macos/arm64/snapshot/ffmpeg.zip"
            ),
            None,
            "a permalink has no /download/macos/ segment"
        );
        assert_eq!(
            martin_riedl_build_id_from_url("https://example.com/download/macos/ffmpeg.zip"),
            None,
            "a URL without arch and id segments has no build id"
        );
    }

    /// The jellyfin archive basename carries the version the canonical leg
    /// records, and the repository's pointer file names exactly that archive,
    /// so the resolved URL and the leg cannot drift.
    #[test]
    fn jellyfin_version_parses_from_the_portable_archive_name() {
        assert_eq!(
            jellyfin_version_from_archive_name(
                "https://repo.jellyfin.org/files/ffmpeg/macos/latest-8.x/arm64/\
                 jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz"
            )
            .as_deref(),
            Some("8.1.3-1"),
        );
        assert_eq!(
            jellyfin_version_from_archive_name("https://example.com/ffmpeg.zip"),
            None,
            "a martin-riedl-shaped basename carries no jellyfin version"
        );
    }

    /// The macOS leg derives from whichever chain member actually served a
    /// fetch — martin-riedl download URLs parse to the build id, jellyfin
    /// portable archives to their version, and neither-permalink nor foreign
    /// URLs leave the canonical version alone.
    #[test]
    fn macos_leg_parses_from_actual_serving_urls() {
        assert_eq!(
            macos_leg_from_url("https://ffmpeg.martin-riedl.de/download/macos/x86_64/1759500000_N-127260-g7bc3576910/ffmpeg.zip").as_deref(),
            Some("1759500000_N-127260-g7bc3576910"),
        );
        assert_eq!(
            macos_leg_from_url(
                "https://repo.jellyfin.org/files/ffmpeg/macos/latest-8.x/x86_64/\
                 jellyfin-ffmpeg_8.1.3-1_portable_mac64-gpl.tar.xz"
            )
            .as_deref(),
            Some("8.1.3-1"),
        );
        assert_eq!(
            macos_leg_from_url(
                "https://ffmpeg.martin-riedl.de/redirect/latest/macos/x86_64/snapshot/ffmpeg.zip"
            ),
            None,
            "an unredirected permalink reveals no build id",
        );
    }

    /// A macOS leg standing in for a resolved martin-riedl build id, so the
    /// chain tests can name one without probing the site.
    const TEST_MACOS_LEG: &str = "1759500000_N-127260-g7bc3576910";

    /// An autobuild tag standing in for a resolved rolling tag, so the
    /// identity tests can name one without reaching the GitHub API.
    const TEST_AUTOBUILD_TAG: &str = "autobuild-2025-07-15-12-00";

    /// The asset names the mocked autobuild tag publishes, as
    /// [`super::resolve_autobuild_assets`] returns them.
    ///
    /// The names are the four the aliases already carry, because upstream
    /// publishes one name per flavor and serves it from both the tag and the
    /// `latest` alias path. A seeded release therefore selects the same
    /// basenames through the tag as it does through the alias.
    const TEST_AUTOBUILD_ASSETS: [&str; 4] = [
        "ffmpeg-master-latest-win64-gpl-shared.zip",
        "ffmpeg-master-latest-win64-gpl.zip",
        "ffmpeg-master-latest-linux64-gpl-shared.tar.xz",
        "ffmpeg-master-latest-linux64-gpl.tar.xz",
    ];

    /// Returns [`TEST_AUTOBUILD_ASSETS`] in the owned shape `sources` reads.
    fn test_autobuild_assets() -> Vec<String> {
        TEST_AUTOBUILD_ASSETS.iter().map(|name| (*name).to_string()).collect()
    }

    /// A hand-built jellyfin fallback standing in for a repository read, so
    /// the chain tests do not depend on the network.
    fn test_jellyfin_fallback() -> JellyfinMacosFallback {
        let base = JELLYFIN_BASE_DEFAULT;
        let mut urls = BTreeMap::new();
        urls.insert(
            "aarch64".to_string(),
            format!(
                "{base}/files/ffmpeg/macos/latest-8.x/arm64/\
                 jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz"
            ),
        );
        urls.insert(
            "x86_64".to_string(),
            format!(
                "{base}/files/ffmpeg/macos/latest-8.x/x86_64/\
                 jellyfin-ffmpeg_8.1.3-1_portable_mac64-gpl.tar.xz"
            ),
        );
        JellyfinMacosFallback { version: "8.1.3-1".to_string(), urls }
    }

    /// The layout is declared per source, not per tool: the FFmpeg-Builds
    /// legs are single-rooted and strip one component, while both macOS legs
    /// are flat archives and strip nothing.
    #[test]
    fn sources_declare_a_layout_per_archive_family() {
        let _env = crate::example_isolation::lock_process_env();
        let fetch = sources(&VersionSpec::Latest, None, TEST_MACOS_LEG, TEST_AUTOBUILD_TAG, &[]);
        for source in &fetch.sources {
            let expected = if source.os == "macos" { MACOS_LAYOUT } else { FFMPEG_BUILDS_LAYOUT };
            assert_eq!(
                source.layout, expected,
                "os {} declares its archive family's layout",
                source.os
            );
        }
        assert_ne!(
            FFMPEG_BUILDS_LAYOUT.strip_components, MACOS_LAYOUT.strip_components,
            "the two families differ, or the loop above could not tell them apart"
        );
    }

    /// `Latest` builds one chain per macOS architecture — the snapshot
    /// permalink, the release permalink, then the resolved jellyfin archive —
    /// alongside the unchanged Windows and Linux sources. Two macOS
    /// sources on one OS label is what makes the sync layer's arch-segmented
    /// content keys kick in.
    #[test]
    fn sources_latest_chains_snapshot_release_then_jellyfin_for_both_arches() {
        let _env = crate::example_isolation::lock_process_env();
        let jellyfin = test_jellyfin_fallback();
        let fetch =
            sources(&VersionSpec::Latest, Some(&jellyfin), TEST_MACOS_LEG, TEST_AUTOBUILD_TAG, &[]);

        let macos: Vec<&ResolvedSource> =
            fetch.sources.iter().filter(|s| s.os == "macos").collect();
        assert_eq!(macos.len(), 2, "one macOS source per architecture");
        assert_eq!(macos[0].arch, "aarch64");
        assert_eq!(macos[1].arch, "x86_64");
        for source in &macos {
            let SourceProducer::Fetch { urls } = &source.producer else {
                panic!("expected Fetch producer")
            };
            let archive = jellyfin.urls.get(&source.arch).expect("every arch has an archive");
            assert_eq!(
                urls,
                &[
                    martin_riedl_permalink(&source.arch, MartinRiedlChannel::Snapshot),
                    martin_riedl_permalink(&source.arch, MartinRiedlChannel::Release),
                    archive.clone(),
                ],
                "snapshot first, release second, jellyfin last"
            );
        }

        let oses: Vec<&str> = fetch.sources.iter().map(|s| s.os.as_str()).collect();
        assert_eq!(oses, vec!["windows", "macos", "macos", "linux"]);
    }

    /// Returns the URL list one OS leg holds.
    ///
    /// # Panics
    ///
    /// Panics when the fetch holds no source for `os`, since every ffmpeg
    /// fetch covers Windows, both macOS arches, and Linux.
    fn leg_urls_of<'a>(fetch: &'a ResolvedToolFetch, os: &str) -> &'a [String] {
        let source = fetch.sources.iter().find(|source| source.os == os).expect("leg exists");
        let SourceProducer::Fetch { urls } = &source.producer else {
            panic!("expected Fetch producer")
        };
        urls
    }

    /// Builds the four URLs one leg is expected to hold: the non-shared tag
    /// asset, the shared tag asset, then the two `latest/download` aliases.
    ///
    /// The strings are spelled out rather than produced through the production
    /// builder, so a change to the composition fails this assertion instead of
    /// being restated back to it.
    fn expected_leg_urls(token: &str, suffix: &str) -> Vec<String> {
        let download = crate::tools::provider::github_download_base();
        let tag = TEST_AUTOBUILD_TAG;
        let alias = |flavor: &str| {
            format!(
                "{download}/FFmpeg-Builds/FFmpeg-Builds/releases/latest/download/\
                 ffmpeg-master-latest-{token}{flavor}{suffix}"
            )
        };
        vec![
            format!(
                "{download}/FFmpeg-Builds/FFmpeg-Builds/releases/download/{tag}/\
                 ffmpeg-master-latest-{token}{suffix}"
            ),
            format!(
                "{download}/FFmpeg-Builds/FFmpeg-Builds/releases/download/{tag}/\
                 ffmpeg-master-latest-{token}-shared{suffix}"
            ),
            alias(""),
            alias("-shared"),
        ]
    }

    /// The Windows and Linux legs prefer the tag's own assets and keep the
    /// `latest/download` aliases behind them.
    ///
    /// The order is the contract: the tag is what serves, and the aliases are a
    /// fallback a missing asset list can leave on its own. The plain build is
    /// preferred over the shared one in both halves, so a chain that loses the
    /// shared asset still has three addresses rather than two.
    #[test]
    fn sources_prefers_tag_assets_then_keeps_the_latest_fallbacks() {
        let _env = crate::example_isolation::lock_process_env();
        let fetch = sources(
            &VersionSpec::Latest,
            None,
            TEST_MACOS_LEG,
            TEST_AUTOBUILD_TAG,
            &test_autobuild_assets(),
        );
        assert_eq!(
            leg_urls_of(&fetch, "windows"),
            expected_leg_urls("win64-gpl", ".zip"),
            "windows: plain tag asset, shared tag asset, then the two aliases"
        );
        assert_eq!(
            leg_urls_of(&fetch, "linux"),
            expected_leg_urls("linux64-gpl", ".tar.xz"),
            "linux: plain tag asset, shared tag asset, then the two aliases"
        );

        // One flavor present: the shared tag asset leads and the shared alias
        // is still last, because the alias list does not depend on the resolved
        // names. Both Windows and Linux legs are checked, since each selects
        // its own asset pair.
        let shared_only =
            vec![TEST_AUTOBUILD_ASSETS[0].to_string(), TEST_AUTOBUILD_ASSETS[2].to_string()];
        let fetch =
            sources(&VersionSpec::Latest, None, TEST_MACOS_LEG, TEST_AUTOBUILD_TAG, &shared_only);
        for (os, token, suffix) in
            [("windows", "win64-gpl", ".zip"), ("linux", "linux64-gpl", ".tar.xz")]
        {
            let urls = leg_urls_of(&fetch, os);
            assert_eq!(urls.len(), 3, "{os}: one tag asset plus the two aliases: {urls:?}");
            assert_eq!(
                urls[0],
                expected_leg_urls(token, suffix)[1],
                "{os}: the shared tag asset is selected when the plain one is missing"
            );
            assert_eq!(
                urls[2],
                expected_leg_urls(token, suffix)[3],
                "{os}: the shared alias is still last"
            );
        }

        // An empty list is the degraded chain: the aliases alone, in the same
        // order they take behind a tag asset.
        let fetch = sources(&VersionSpec::Latest, None, TEST_MACOS_LEG, TEST_AUTOBUILD_TAG, &[]);
        let full = expected_leg_urls("win64-gpl", ".zip");
        assert_eq!(leg_urls_of(&fetch, "windows"), &full[2..], "the aliases alone remain");
        let full = expected_leg_urls("linux64-gpl", ".tar.xz");
        assert_eq!(leg_urls_of(&fetch, "linux"), &full[2..], "the aliases alone remain");
    }

    /// Without a resolved fallback the macOS chains keep their two
    /// martin-riedl candidates and invent nothing: an unreadable repository
    /// shortens the chain instead of producing a URL for a nameless archive.
    #[test]
    fn sources_latest_omits_jellyfin_when_the_repository_was_unreadable() {
        let _env = crate::example_isolation::lock_process_env();
        let fetch =
            sources(&VersionSpec::Latest, None, UNRESOLVED_MACOS_LEG, TEST_AUTOBUILD_TAG, &[]);

        for source in fetch.sources.iter().filter(|s| s.os == "macos") {
            let SourceProducer::Fetch { urls } = &source.producer else {
                panic!("expected Fetch producer")
            };
            assert_eq!(
                urls,
                &[
                    martin_riedl_permalink(&source.arch, MartinRiedlChannel::Snapshot),
                    martin_riedl_permalink(&source.arch, MartinRiedlChannel::Release),
                ],
                "a missing fallback leaves the two permalinks and nothing else"
            );
        }
    }

    /// `Exact { tag }` embeds the tag as the martin-riedl build id in the
    /// versioned download URLs of the **macOS** arches, with the jellyfin
    /// fallback still chained behind it. The Windows and Linux sources keep
    /// fetching `latest/download` under `Exact`; their alias shape is pinned by
    /// `sources_declare_the_autobuild_tag_as_the_alias_sources_identity`.
    #[test]
    fn sources_exact_builds_versioned_download_urls_for_macos_arches() {
        let _env = crate::example_isolation::lock_process_env();
        let build_id = "1759500000_N-127260-g7bc3576910";
        let target = VersionSpec::Exact(VersionSpecFields {
            vcs_hash: None,
            version: None,
            tag: Some(build_id.to_string()),
        });
        let jellyfin = test_jellyfin_fallback();
        let fetch = sources(&target, Some(&jellyfin), build_id, TEST_AUTOBUILD_TAG, &[]);

        for source in fetch.sources.iter().filter(|s| s.os == "macos") {
            let SourceProducer::Fetch { urls } = &source.producer else {
                panic!("expected Fetch producer")
            };
            let archive = jellyfin.urls.get(&source.arch).expect("every arch has an archive");
            assert_eq!(
                urls,
                &[martin_riedl_download_url(&source.arch, build_id), archive.clone()],
                "a pinned build id addresses the versioned download directly"
            );
        }
    }

    /// The Windows and Linux legs hold a candidate list whose head is the tag
    /// asset and whose tail is the alias: the tag serves, the alias is the
    /// fallback, so both shapes exist while the tag asset list is readable. The
    /// tag is the content-cache identity of every candidate, since a tag URL
    /// carries it in the path and an alias path never changes. `Exact` rewrites
    /// only the macOS URLs, so those two legs keep the same candidates in
    /// either arm.
    #[test]
    fn sources_declare_the_autobuild_tag_as_the_alias_sources_identity() {
        let _env = crate::example_isolation::lock_process_env();
        let fetch = sources(
            &VersionSpec::Latest,
            None,
            TEST_MACOS_LEG,
            TEST_AUTOBUILD_TAG,
            &test_autobuild_assets(),
        );
        for source in fetch.sources.iter().filter(|s| s.os != "macos") {
            assert_eq!(
                source.identity.as_deref(),
                Some(TEST_AUTOBUILD_TAG),
                "a tag asset and its alias are keyed by the tag they resolved to"
            );
        }

        let target = VersionSpec::Exact(VersionSpecFields {
            vcs_hash: None,
            version: None,
            tag: Some(TEST_MACOS_LEG.to_string()),
        });
        let exact = sources(&target, None, TEST_MACOS_LEG, TEST_AUTOBUILD_TAG, &[]);
        for source in exact.sources.iter().filter(|s| s.os != "macos") {
            assert_eq!(
                source.identity.as_deref(),
                Some(TEST_AUTOBUILD_TAG),
                "`Exact` rewrites only the macOS URLs, so the alias sources still key the tag"
            );
        }
    }

    /// Both martin-riedl permalink candidates carry the resolved macOS leg as
    /// their content-cache identity, so a rotated build is a cache miss rather
    /// than a cached payload served under the new build's name. The unresolved
    /// sentinel is not an identity and must not be keyed; a pinned build id
    /// addresses one versioned download whose URL is its own identity.
    #[test]
    fn sources_declare_the_macos_leg_as_the_permalink_identity() {
        let _env = crate::example_isolation::lock_process_env();
        let jellyfin = test_jellyfin_fallback();
        let fetch =
            sources(&VersionSpec::Latest, Some(&jellyfin), TEST_MACOS_LEG, TEST_AUTOBUILD_TAG, &[]);

        for source in fetch.sources.iter().filter(|s| s.os == "macos") {
            assert_eq!(
                source.identity.as_deref(),
                Some(TEST_MACOS_LEG),
                "a permalink source is keyed by the build its permalinks resolve to"
            );
        }

        let unresolved =
            sources(&VersionSpec::Latest, None, UNRESOLVED_MACOS_LEG, TEST_AUTOBUILD_TAG, &[]);
        for source in unresolved.sources.iter().filter(|s| s.os == "macos") {
            assert_eq!(
                source.identity, None,
                "the unresolved sentinel names no build, so no permalink source is keyed by it"
            );
        }

        let target = VersionSpec::Exact(VersionSpecFields {
            vcs_hash: None,
            version: None,
            tag: Some(TEST_MACOS_LEG.to_string()),
        });
        let exact = sources(&target, Some(&jellyfin), TEST_MACOS_LEG, TEST_AUTOBUILD_TAG, &[]);
        for source in exact.sources.iter().filter(|s| s.os == "macos") {
            assert_eq!(
                source.identity, None,
                "a pinned build id addresses one versioned download, which is its own identity"
            );
        }
    }

    /// The permalink probe reads the build id out of the final redirect
    /// target and caches it under the permalink URL (the same key the fetch
    /// phase caches its bytes under); the second resolve is a cache hit.
    #[tokio::test]
    async fn resolve_macos_leg_serves_the_probed_build_id_then_the_cache() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let build_id = "1759500000_N-127260-g7bc3576910";
        let permalink_path = "/redirect/latest/macos/arm64/snapshot/ffmpeg.zip";
        Mock::given(method("GET"))
            .and(path(permalink_path))
            .respond_with(ResponseTemplate::new(302).insert_header(
                "location",
                format!("/download/macos/arm64/{build_id}/ffmpeg.zip").as_str(),
            ))
            .mount(&server)
            .await;
        // The redirected request lands here; any body would do, the probe only
        // reads the final URL.
        Mock::given(method("GET"))
            .and(path(format!("/download/macos/arm64/{build_id}/ffmpeg.zip")))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let dir = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = mediapm_conductor::cache::Cache::open(
            dir.path(),
            &[mediapm_conductor::cache::CacheDomainConfig {
                domain: "tool_metadata".to_string(),
                index_file_name: "tool_metadata.json".to_string(),
                entry_ttl_seconds: mediapm_conductor::cache::ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("cache open");
        let tracker = MetadataCacheTracker::new(&cache, "tool_metadata");

        let _env = crate::example_isolation::lock_process_env();
        // SAFETY: the env lock the guard holds scopes this process-global seam
        // to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(MARTIN_RIEDL_BASE_ENV, server.uri());
        }

        let (leg, cached) = resolve_macos_leg(Some(&tracker), None).await;
        assert_eq!(leg, build_id, "the probe parses the build id from the redirect target");
        assert!(!cached, "the first resolve goes to the network");

        let (leg_again, cached_again) = resolve_macos_leg(Some(&tracker), None).await;
        assert_eq!(leg_again, build_id, "the cached id survives across resolves");
        assert!(cached_again, "the second resolve is served from the metadata cache");

        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(MARTIN_RIEDL_BASE_ENV);
        }
        cache.shutdown().await;
    }

    /// martin-riedl answers `HEAD` with 404 and serves only `GET`, so a probe
    /// that relied on `HEAD` could never read the build id out of the redirect
    /// target. It degraded to the jellyfin version instead, while the fetch
    /// observed the real martin-riedl build id and stored it — so the resolve
    /// leg and the stored composite disagreed on every later sync, and ffmpeg
    /// plus its same-step dependents re-provisioned instead of skipping.
    ///
    /// The probe therefore walks the same method the fetch walks, and carries a
    /// one-byte `Range` so the redirect target is known without the payload.
    #[tokio::test]
    async fn resolve_macos_leg_reads_the_redirect_target_from_a_get_only_source() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let build_id = "1791650033_N-127260-g7bc3576910";
        let permalink_path = "/redirect/latest/macos/arm64/snapshot/ffmpeg.zip";
        // The live martin-riedl shape: a `HEAD` is refused outright.
        Mock::given(method("HEAD")).respond_with(ResponseTemplate::new(404)).mount(&server).await;
        Mock::given(method("GET"))
            .and(path(permalink_path))
            .and(header("range", "bytes=0-0"))
            .respond_with(ResponseTemplate::new(302).insert_header(
                "location",
                format!("/download/macos/arm64/{build_id}/ffmpeg.zip").as_str(),
            ))
            .mount(&server)
            .await;
        // The redirect target; the probe reads its URL and never its body.
        Mock::given(method("GET"))
            .and(path(format!("/download/macos/arm64/{build_id}/ffmpeg.zip")))
            .respond_with(ResponseTemplate::new(206).set_body_bytes(b"x".as_slice()))
            .mount(&server)
            .await;

        let _env = crate::example_isolation::lock_process_env();
        // SAFETY: the env lock the guard holds scopes this process-global seam
        // to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(MARTIN_RIEDL_BASE_ENV, server.uri());
        }

        // A jellyfin fallback is offered, so a degraded probe is visible as its
        // version rather than as the unresolved sentinel.
        let (leg, cached) = resolve_macos_leg(None, Some("8.1.3-1")).await;
        assert_eq!(
            leg, build_id,
            "the probe must follow the GET redirect; a HEAD-only probe degrades to 8.1.3-1 \
             while the fetch stores this build id, and the two never agree"
        );
        assert!(!cached, "the first resolve goes to the network");

        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(MARTIN_RIEDL_BASE_ENV);
        }
    }

    /// A permalink that answers the probe with an error degrades to the
    /// resolved jellyfin version as the leg instead of failing the resolve:
    /// the chain still holds its candidates, and fetch feedback corrects the
    /// canonical version if the primary serves later. With no resolved
    /// fallback the leg is the explicit unresolved sentinel.
    #[tokio::test]
    async fn resolve_macos_leg_falls_back_to_the_jellyfin_version_when_the_probe_fails() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        // The permalink's default answer is 404, but mount it explicitly so
        // the refusal is this test's fixture rather than wiremock's silence.
        Mock::given(method("GET")).respond_with(ResponseTemplate::new(404)).mount(&server).await;

        let _env = crate::example_isolation::lock_process_env();
        // SAFETY: the env lock the guard holds scopes this process-global seam
        // to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(MARTIN_RIEDL_BASE_ENV, server.uri());
        }

        let (leg, cached) = resolve_macos_leg(None, Some("8.1.3-1")).await;
        assert_eq!(
            leg, "8.1.3-1",
            "a failed probe records the resolved jellyfin version as the leg"
        );
        assert!(!cached, "nothing usable was cached");

        let (unresolved, _) = resolve_macos_leg(None, None).await;
        assert_eq!(
            unresolved, UNRESOLVED_MACOS_LEG,
            "with no resolved fallback the leg says so instead of inventing a version"
        );

        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(MARTIN_RIEDL_BASE_ENV);
        }
    }

    /// The jellyfin index names several build lines; the highest number wins,
    /// compared numerically so `latest-10.x` beats `latest-9.x`.
    #[test]
    fn newest_jellyfin_major_line_picks_numerically_and_ignores_other_entries() {
        let listing = "<a href=\"../\">../</a>\n\
                       <a href=\"latest-6.x/\">latest-6.x/</a>\n\
                       <a href=\"9.x/\">9.x/</a>\n\
                       <a href=\"latest-9.x/\">latest-9.x/</a>\n\
                       <a href=\"latest-10.x/\">latest-10.x/</a>\n\
                       <a href=\"latest-old.x/\">latest-old.x/</a>";
        assert_eq!(newest_jellyfin_major_line(listing).as_deref(), Some("latest-10.x"));
        assert_eq!(newest_jellyfin_major_line("<a href=\"../\">../</a>"), None);
    }

    /// A pointer file names the archive to fetch; anything that is not a
    /// jellyfin archive name is refused rather than turned into a URL.
    #[test]
    fn jellyfin_pointer_filename_accepts_only_archive_names() {
        assert_eq!(
            jellyfin_pointer_filename(
                "jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz\n",
                "macarm64"
            )
            .as_deref(),
            Some("jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz"),
        );
        assert_eq!(
            jellyfin_pointer_filename(
                "jellyfin-ffmpeg_8.1.3-1_portable_mac64-gpl.tar.xz",
                "macarm64"
            ),
            None,
            "the other architecture's archive is not this architecture's",
        );
        assert_eq!(jellyfin_pointer_filename("<html>nope</html>", "mac64"), None);
    }

    /// The repository is read for its newest build line and each
    /// architecture's pointer file; the resolved URLs name the archives the
    /// repository currently serves, and the second resolve is a cache hit.
    #[tokio::test]
    async fn resolve_jellyfin_macos_fallback_reads_the_newest_line_then_the_cache() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/files/ffmpeg/macos/"))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                "<a href=\"../\">../</a><a href=\"latest-7.x/\">latest-7.x/</a><a href=\"latest-8.x/\">latest-8.x/</a>",
            ))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/files/ffmpeg/macos/latest-8.x/arm64/macarm64-gpl.txt"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz\n"),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/files/ffmpeg/macos/latest-8.x/x86_64/mac64-gpl.txt"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("jellyfin-ffmpeg_8.1.3-1_portable_mac64-gpl.tar.xz\n"),
            )
            .mount(&server)
            .await;

        let dir = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = mediapm_conductor::cache::Cache::open(
            dir.path(),
            &[mediapm_conductor::cache::CacheDomainConfig {
                domain: "tool_metadata".to_string(),
                index_file_name: "tool_metadata.json".to_string(),
                entry_ttl_seconds: mediapm_conductor::cache::ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("cache open");
        let tracker = MetadataCacheTracker::new(&cache, "tool_metadata");

        let _env = crate::example_isolation::lock_process_env();
        // SAFETY: the env lock the guard holds scopes this process-global seam
        // to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(JELLYFIN_BASE_ENV, server.uri());
        }

        let (fallback, cached) = resolve_jellyfin_macos_fallback(Some(&tracker)).await;
        let fallback = fallback.expect("the repository answers with a usable fallback");
        assert_eq!(fallback.version, "8.1.3-1", "the version comes from the pointer file");
        assert_eq!(
            fallback.urls.get("aarch64").map(String::as_str),
            Some(
                format!(
                    "{}/files/ffmpeg/macos/latest-8.x/arm64/\
                     jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz",
                    server.uri()
                )
                .as_str()
            ),
            "the aarch64 archive URL names the pointer file's archive",
        );
        assert_eq!(
            fallback.urls.get("x86_64").map(String::as_str),
            Some(
                format!(
                    "{}/files/ffmpeg/macos/latest-8.x/x86_64/\
                     jellyfin-ffmpeg_8.1.3-1_portable_mac64-gpl.tar.xz",
                    server.uri()
                )
                .as_str()
            ),
            "the x86_64 archive URL names the pointer file's archive",
        );
        assert!(!cached, "the first resolve goes to the network");

        let (fallback_again, cached_again) = resolve_jellyfin_macos_fallback(Some(&tracker)).await;
        assert_eq!(fallback_again, Some(fallback), "the cached fallback survives across resolves");
        assert!(cached_again, "the second resolve is served from the metadata cache");

        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(JELLYFIN_BASE_ENV);
        }
        cache.shutdown().await;
    }

    /// An unreadable index is not a failure: the macOS chain drops to its
    /// martin-riedl candidates rather than aborting the resolve.
    #[tokio::test]
    async fn resolve_jellyfin_macos_fallback_degrades_when_the_index_is_unreadable() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET")).respond_with(ResponseTemplate::new(404)).mount(&server).await;

        let _env = crate::example_isolation::lock_process_env();
        // SAFETY: the env lock the guard holds scopes this process-global seam
        // to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(JELLYFIN_BASE_ENV, server.uri());
        }

        let (fallback, cached) = resolve_jellyfin_macos_fallback(None).await;
        assert_eq!(fallback, None, "an unreadable repository yields no fallback");
        assert!(!cached, "nothing was cached");

        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(JELLYFIN_BASE_ENV);
        }
    }

    async fn spawn_jellyfin_pointer_barrier_server()
    -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let barrier = std::sync::Arc::clone(&barrier);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let mut read = 0usize;
                    loop {
                        let n = socket.read(&mut buf[read..]).await.unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        read += n;
                        if buf[..read].windows(4).any(|window| window == b"\r\n\r\n") {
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
                        .unwrap_or("");
                    let (status, body): (&str, String) = if path == "/files/ffmpeg/macos/" {
                        ("200 OK", "<a href=\"latest-8.x/\">latest-8.x/</a>".to_string())
                    } else if path.ends_with("macarm64-gpl.txt") {
                        barrier.wait().await;
                        (
                            "200 OK",
                            "jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz\n".to_string(),
                        )
                    } else if path.ends_with("mac64-gpl.txt") {
                        barrier.wait().await;
                        (
                            "200 OK",
                            "jellyfin-ffmpeg_8.1.3-1_portable_mac64-gpl.tar.xz\n".to_string(),
                        )
                    } else {
                        ("404 Not Found", String::new())
                    };
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        (addr, server)
    }

    /// The two per-architecture pointer reads run concurrently after the index
    /// names the line. A serial loop would block the first pointer on the gate
    /// while never issuing the second, so the bounded timeout would fire.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn resolve_jellyfin_macos_fallback_reads_pointer_files_concurrently() {
        let (addr, server) = spawn_jellyfin_pointer_barrier_server().await;
        let dir = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = mediapm_conductor::cache::Cache::open(
            dir.path(),
            &[mediapm_conductor::cache::CacheDomainConfig {
                domain: "tool_metadata".to_string(),
                index_file_name: "tool_metadata.json".to_string(),
                entry_ttl_seconds: mediapm_conductor::cache::ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("cache open");
        let tracker = MetadataCacheTracker::new(&cache, "tool_metadata");

        let _env = crate::example_isolation::lock_process_env();
        // SAFETY: the env lock the guard holds scopes this process-global seam
        // to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(JELLYFIN_BASE_ENV, format!("http://{addr}"));
        }

        let (fallback, cached) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            resolve_jellyfin_macos_fallback(Some(&tracker)),
        )
        .await
        .expect("pointer reads must overlap; a serial loop deadlocks on the barrier");
        let fallback = fallback.expect("both pointer files answered with a usable archive name");
        assert_eq!(fallback.version, "8.1.3-1");
        assert_eq!(
            fallback.urls.get("aarch64").map(String::as_str),
            Some(
                format!(
                    "http://{addr}/files/ffmpeg/macos/latest-8.x/arm64/\
                     jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz"
                )
                .as_str()
            ),
        );
        assert_eq!(
            fallback.urls.get("x86_64").map(String::as_str),
            Some(
                format!(
                    "http://{addr}/files/ffmpeg/macos/latest-8.x/x86_64/\
                     jellyfin-ffmpeg_8.1.3-1_portable_mac64-gpl.tar.xz"
                )
                .as_str()
            ),
        );
        assert!(!cached, "the uncached resolve reads the network");

        // SAFETY: same env-lock scope as the set above.
        unsafe {
            std::env::remove_var(JELLYFIN_BASE_ENV);
        }
        server.abort();
        cache.shutdown().await;
    }

    /// Both macOS base seams answer their overrides in a debug build,
    /// which is what lets a test serve the permalinks and the repository from
    /// a local server.
    #[test]
    fn macos_base_seams_return_their_overrides() {
        let _env = crate::example_isolation::lock_process_env();
        // SAFETY: the env lock the guard holds scopes these process-global
        // seams to this test, per the documented MEDIAPM_* mutation-scope rule.
        unsafe {
            std::env::set_var(MARTIN_RIEDL_BASE_ENV, "http://127.0.0.1:9/martin-riedl");
            std::env::set_var(JELLYFIN_BASE_ENV, "http://127.0.0.1:9/jellyfin");
        }
        assert_eq!(martin_riedl_base(), "http://127.0.0.1:9/martin-riedl");
        assert_eq!(jellyfin_base(), "http://127.0.0.1:9/jellyfin");
        assert_eq!(
            martin_riedl_permalink("aarch64", MartinRiedlChannel::Snapshot),
            "http://127.0.0.1:9/martin-riedl/redirect/latest/macos/arm64/snapshot/ffmpeg.zip",
            "the permalink is built from the seam, not from the production host"
        );
        // SAFETY: same env-lock scope as the sets above.
        unsafe {
            std::env::remove_var(MARTIN_RIEDL_BASE_ENV);
            std::env::remove_var(JELLYFIN_BASE_ENV);
        }
    }

    /// A `-shared` build stays a best-effort fallback: its versioned libraries
    /// are reached only through links, and the stripped payload drops them with
    /// a warning instead of failing. What is left must still be a usable
    /// payload holding the `ffmpeg` executable.
    #[tokio::test]
    async fn shared_shaped_archive_yields_ffmpeg_and_one_skipped_link_warning() {
        use std::io::Write as _;

        use mediapm_cas::InMemoryCas;
        use mediapm_conductor::tools::provider::{
            DownloadedSource, DownloadedSources, SourceProducer, process_tool_sources,
        };

        fn zip(entries: &[(&str, &[u8], u32)]) -> Vec<u8> {
            let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
            for (name, body, mode) in entries {
                let options = zip::write::SimpleFileOptions::default()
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
        let downloaded = DownloadedSources {
            tool_id: "ffmpeg".to_string(),
            entries: vec![DownloadedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Fetch {
                    urls: vec![
                        "https://example.com/ffmpeg-master-latest-linux64-gpl-shared.zip"
                            .to_string(),
                    ],
                },
                expected_size: Some(archive.len() as u64),
                bytes: archive.into(),
                actual_url: None,
                layout: FFMPEG_BUILDS_LAYOUT,
            }],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        };
        let cas = InMemoryCas::default();
        let result =
            process_tool_sources(&downloaded, &cas, None, &mediapm_conductor::TaskPool::new())
                .await
                .expect("the shared archive processes");

        assert_eq!(
            result.os_exec_paths.get("linux").map(String::as_str),
            Some("bin/ffmpeg"),
            "the executable survives the dropped link"
        );
        assert!(
            result.content_map.contains_key("linux/"),
            "the packed payload is recorded under the os slot: {:?}",
            result.content_map.keys().collect::<Vec<_>>()
        );
        assert_eq!(
            result.warnings,
            vec!["tool ffmpeg: skipped 1 link or special archive entries".to_string()],
            "the dropped link is reported, not silently lost and not an error"
        );
    }
}

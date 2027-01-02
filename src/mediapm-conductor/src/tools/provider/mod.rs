//! Tool provider: three-phase pipeline for resolving, fetching, and processing
//! downloadable tool payloads.
//!
//! # Architecture
//!
//! Every managed (externally downloaded) tool goes through three sequential
//! phases. A builtin tool resolves with no sources at all — its step carries no
//! command parts and dispatches in-process — so it passes through the pipeline
//! without fetching or processing anything:
//!
//! 1. **Resolve** — gather metadata, resolve versions, determine sources.
//! 2. **Fetch** — download or generate bytes for each source.
//! 3. **Process** — unpack and pack archives in one pass, import to CAS,
//!    build content map.
//!
//! The entire module is gated behind the `tool-presets` feature since all types
//! reference progress types from `mediapm-utils` that are behind that gate.
//!
//! # Concurrency
//!
//! The asynchronous work of a phase runs as joined futures: each source's
//! future is polled inline by `buffer_unordered` and bounded by the
//! [`TaskPool`] handle the caller passes in, whose optional cap comes from
//! `MEDIAPM_SOURCE_FETCH_CONCURRENCY`. Joined futures may borrow the budget and
//! the resolved sources, which is why they are not spawned through
//! [`TaskPool::spawn_io`] (that requires `'static`). The same handle's
//! cancellation token is checked at every source and archive-member
//! checkpoint, and its CPU workers run synchronous work (binary hashing and
//! archive packing) through [`TaskPool::spawn_cpu`], so one source's pack never
//! blocks another source's turn.

#![cfg(feature = "tool-presets")]

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use futures_util::stream::{self, StreamExt};

use crate::task_pool::TaskPool;
use mediapm_utils::progress::{
    MultiItemBudget, ProviderPhase, ProviderProgressCallback, ProviderProgressSnapshot,
    ProviderProgressState,
};

// ---------------------------------------------------------------------------
// Archive format constants (private — inferred internally in phase 3)
// ---------------------------------------------------------------------------

const ARCHIVE_ZIP: &str = "zip";
const ARCHIVE_TAR_GZ: &str = "tar.gz";
const ARCHIVE_TAR_XZ: &str = "tar.xz";

/// Maximum number of sources to probe concurrently for expected sizes.
/// Covers all current tools (≤3 sources) with headroom.
pub const MAX_LOOKAHEAD: usize = 16;

/// Byte threshold between sub-entry progress callbacks during
/// extraction/compression (64 KB).
const SUB_ENTRY_CHUNK: u64 = 65536;

/// Separates a source URL from its resolved identity inside a content-cache
/// key.
const CONTENT_CACHE_IDENTITY_SEPARATOR: &str = "#identity=";

pub(crate) use crate::tools::PAYLOAD_README_FILE_NAME;
use crate::tools::payload_readme::{
    PayloadReadmeProvenance, PayloadReadmeRow, render_payload_readme,
};

/// OS label order used by the payload README's asset table.
///
/// Mirrors `mediapm_platforms::PLATFORMS`, the single source of truth for the
/// platform matrix. It is restated because `mediapm-conductor` does not depend
/// on `mediapm-platforms`: the matrix is consumed by the `mediapm` façade and
/// its cross-build tooling, and pulling it into the orchestration crate to
/// order three labels would widen that crate's dependency surface for a
/// presentation detail. A label outside the list sorts after every known one,
/// alphabetically among itself, so the ordering stays total and stable.
///
/// Public so the `mediapm` façade, which depends on both crates, can assert
/// the restatement still equals the matrix.
pub const PAYLOAD_README_OS_ORDER: [&str; 3] = ["linux", "macos", "windows"];

/// Content-cache key for one source URL.
///
/// A URL that is itself an identity — a `{version}`-templated release asset,
/// a pinned build's download — is keyed by the URL alone. A moving target — a
/// permalink that 302-redirects to a versioned download, or any `latest` alias
/// whose asset changes when upstream rotates — also carries its resolved
/// identity, so the bytes cached for one build can never answer for another:
/// without it the entry is found again on every sync, its last-use clock is
/// refreshed, and the payload freezes while the state records the newer build.
fn content_cache_key(url: &str, identity: Option<&str>) -> String {
    match identity {
        Some(identity) => format!("{url}{CONTENT_CACHE_IDENTITY_SEPARATOR}{identity}"),
        None => url.to_string(),
    }
}

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// Config version specification — used at the serde boundary.
///
/// Deserialized from:
/// - `"latest"` → fetch the latest available version
/// - `"inherit"` → use the dependency tool's global version spec (deps only)
/// - `{ vcs_hash?, version?, tag? }` → exact specification with optional fields
///
/// `Inherit` is resolved away before reaching internal code (see
/// [`VersionSpec`] for the resolved variant).
///
/// Custom serde is used instead of `#[serde(untagged)]` because unit variants
/// in an untagged enum serialize to JSON `null`, but we need string values
/// `"latest"` and `"inherit"` (matching the Nickel schema and JSON output).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigVersionSpec {
    /// `"latest"` — fetch the latest available version.
    Latest,
    /// `"inherit"` — use the dependency tool's global version spec.
    Inherit,
    /// `{ vcs_hash?, version?, tag? }` — exact fields.
    Exact(VersionSpecFields),
}

impl Serialize for ConfigVersionSpec {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            ConfigVersionSpec::Latest => serializer.serialize_str("latest"),
            ConfigVersionSpec::Inherit => serializer.serialize_str("inherit"),
            ConfigVersionSpec::Exact(fields) => fields.serialize(serializer),
        }
    }
}

impl<'de> serde::Deserialize<'de> for ConfigVersionSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de;

        struct ConfigVersionSpecVisitor;

        impl<'de> de::Visitor<'de> for ConfigVersionSpecVisitor {
            type Value = ConfigVersionSpec;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str(
                    "\"latest\", \"inherit\", or an object with vcs_hash/version/tag fields",
                )
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<ConfigVersionSpec, E> {
                match v {
                    "latest" => Ok(ConfigVersionSpec::Latest),
                    "inherit" => Ok(ConfigVersionSpec::Inherit),
                    other => Err(de::Error::invalid_value(de::Unexpected::Str(other), &self)),
                }
            }

            fn visit_map<A: de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<ConfigVersionSpec, A::Error> {
                let fields =
                    VersionSpecFields::deserialize(de::value::MapAccessDeserializer::new(map))?;
                Ok(ConfigVersionSpec::Exact(fields))
            }
        }

        deserializer.deserialize_any(ConfigVersionSpecVisitor)
    }
}

/// Resolved version spec — Inherit has been resolved at the config boundary.
///
/// No `Inherit` variant: that is resolved to the global tool's concrete spec
/// before reaching internal code. Only [`Latest`](VersionSpec::Latest)
/// (re-resolve on every sync) and [`Exact(VersionSpecFields)`](VersionSpec::Exact)
/// (specific version constraints).
///
/// This type is never serialized — only [`ConfigVersionSpec`] has serde.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionSpec {
    /// `"latest"` — fetch the latest available version on every sync.
    Latest,
    /// `{ vcs_hash?, version?, tag? }` — exact fields (at least one required).
    Exact(VersionSpecFields),
}

impl From<&ConfigVersionSpec> for VersionSpec {
    /// Converts the serde-facing spec into the resolved form handed to
    /// provider resolution.
    ///
    /// [`Inherit`](ConfigVersionSpec::Inherit) maps to
    /// [`Latest`](VersionSpec::Latest): `Inherit` is resolved to the global
    /// requirement's concrete spec before dependency resolution, and a
    /// global tool requirement still carrying `Inherit` at this point is
    /// rejected by the caller's post-resolve validation — provider
    /// resolution itself never sees the invalid state.
    fn from(spec: &ConfigVersionSpec) -> Self {
        match spec {
            ConfigVersionSpec::Latest | ConfigVersionSpec::Inherit => VersionSpec::Latest,
            ConfigVersionSpec::Exact(fields) => VersionSpec::Exact(fields.clone()),
        }
    }
}

/// Fields for exact version specification.
///
/// At least one field MUST be non-None (enforced at deserialization via
/// custom validator). Multiple fields may be present; when they are, they
/// must resolve to the same canonical version or provisioning will error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct VersionSpecFields {
    /// Version-control-system hash (git, mercurial, etc.). Exact string match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vcs_hash: Option<String>,
    /// Version string. Exact string match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// VCS tag. Exact string match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
}

impl<'de> serde::Deserialize<'de> for VersionSpecFields {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Raw {
            #[serde(default)]
            vcs_hash: Option<String>,
            #[serde(default)]
            version: Option<String>,
            #[serde(default)]
            tag: Option<String>,
        }
        let raw = Raw::deserialize(deserializer)?;
        let has_any = raw.vcs_hash.is_some() || raw.version.is_some() || raw.tag.is_some();
        if !has_any {
            return Err(serde::de::Error::custom(
                "version_spec object must have at least one of: vcs_hash, version, tag",
            ));
        }
        Ok(Self { vcs_hash: raw.vcs_hash, version: raw.version, tag: raw.tag })
    }
}

/// How phase 2 produces bytes for one source.
///
/// A plain [`Fetch`](Self::Fetch) tries URL candidates in order. A
/// [`Chain`](Self::Chain) tries heterogeneous candidates in order and may mix
/// local files, URL fetches, and external resolver stages. [`NoPayload`](Self::NoPayload)
/// means the tool intentionally has no payload bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceProducer {
    /// Fetch bytes from URL candidates (tried in order).
    Fetch { urls: Vec<String> },
    /// No payload bytes are needed.
    NoPayload,
    /// Try payload candidates in order until one succeeds.
    Chain { candidates: Vec<PayloadCandidate> },
}

/// One candidate in a [`SourceProducer::Chain`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PayloadCandidate {
    /// Read bytes from a local file path.
    LocalFile { path: std::path::PathBuf },
    /// Fetch bytes from URL candidates (tried in order).
    Fetch { urls: Vec<String> },
    /// Resolve bytes through an injected external stage resolver.
    External { stage: ExternalPayloadStage },
}

/// An external payload stage resolved by a [`PayloadStageResolver`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExternalPayloadStage {
    /// Download a named member from a GitHub Actions workflow artifact.
    GithubActionsArtifact {
        /// Repository owner.
        owner: String,
        /// Repository name.
        repo: String,
        /// Workflow file name or id.
        workflow: String,
        /// Artifact name.
        artifact: String,
        /// Member path inside the artifact archive.
        member: String,
    },
    /// Generate payload bytes for a tool/platform target.
    Generated {
        /// Logical tool id.
        tool_id: String,
        /// OS label.
        os: String,
        /// Architecture label.
        arch: String,
    },
}

/// Bytes resolved by an external payload stage.
#[derive(Debug, Clone)]
pub struct ExternalPayloadResult {
    /// Resolved payload bytes.
    pub bytes: Vec<u8>,
    /// Actual source URL or identifier, when known.
    pub actual_url: Option<String>,
    /// Whether the resolver served bytes from its own cache.
    pub cached: bool,
}

/// Resolves external [`PayloadCandidate::External`] stages.
pub trait PayloadStageResolver: Send + Sync {
    /// Resolves one external stage.
    ///
    /// Returns `Ok(None)` when the stage is unavailable and the next candidate
    /// should be tried. Returns `Ok(Some(_))` when bytes were resolved.
    /// Returns `Err` when the stage failed and the next candidate should be
    /// tried.
    fn resolve<'a>(
        &'a self,
        stage: &'a ExternalPayloadStage,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Option<ExternalPayloadResult>, String>>
                + Send
                + 'a,
        >,
    >;
}

impl PayloadCandidate {
    /// Human-readable description for error/warning messages.
    #[must_use]
    pub fn describe(&self) -> String {
        match self {
            Self::LocalFile { path } => format!("local file {}", path.display()),
            Self::Fetch { urls } => {
                if urls.len() == 1 {
                    format!("fetch {}", urls[0])
                } else {
                    format!("fetch [{}]", urls.join(", "))
                }
            }
            Self::External { stage } => format!("external stage {}", stage.describe()),
        }
    }
}

impl ExternalPayloadStage {
    /// Human-readable description for error/warning messages.
    #[must_use]
    pub fn describe(&self) -> String {
        match self {
            Self::GithubActionsArtifact { owner, repo, workflow, artifact, member } => format!(
                "github-actions-artifact {owner}/{repo} workflow={workflow} artifact={artifact} member={member}"
            ),
            Self::Generated { tool_id, os, arch } => {
                format!("generated tool={tool_id} os={os} arch={arch}")
            }
        }
    }
}

impl SourceProducer {
    /// Returns the mutable fetch URL list for a plain [`Fetch`](Self::Fetch) producer.
    ///
    /// Returns `None` for [`NoPayload`](Self::NoPayload) and [`Chain`](Self::Chain);
    /// use [`Self::rewrite_fetch_urls`] to rewrite fetch URLs across variants.
    #[must_use]
    pub fn as_fetch_urls_mut(&mut self) -> Option<&mut Vec<String>> {
        match self {
            Self::Fetch { urls } => Some(urls),
            Self::NoPayload | Self::Chain { .. } => None,
        }
    }

    /// Returns the fetch URL list for a plain [`Fetch`](Self::Fetch) producer.
    #[must_use]
    pub fn as_fetch_urls(&self) -> Option<&[String]> {
        match self {
            Self::Fetch { urls } => Some(urls.as_slice()),
            Self::NoPayload | Self::Chain { .. } => None,
        }
    }

    /// Returns the first declared fetch URL, if any.
    ///
    /// For a chain, this is the first URL of the first [`PayloadCandidate::Fetch`].
    #[must_use]
    pub fn first_declared_fetch_url(&self) -> Option<&str> {
        self.declared_fetch_urls().first().map(String::as_str)
    }

    /// Returns declared fetch URLs for URL/format inspection.
    ///
    /// For a plain [`Fetch`](Self::Fetch), returns its URLs. For a
    /// [`Chain`](Self::Chain), returns the URLs of the first
    /// [`PayloadCandidate::Fetch`]. For [`NoPayload`](Self::NoPayload) or a
    /// chain with no fetch candidate, returns an empty slice.
    #[must_use]
    pub fn declared_fetch_urls(&self) -> &[String] {
        match self {
            Self::Fetch { urls } => urls.as_slice(),
            Self::NoPayload => &[],
            Self::Chain { candidates } => candidates
                .iter()
                .find_map(|candidate| match candidate {
                    PayloadCandidate::Fetch { urls } => Some(urls.as_slice()),
                    PayloadCandidate::LocalFile { .. } | PayloadCandidate::External { .. } => None,
                })
                .unwrap_or(&[]),
        }
    }

    /// Rewrites every fetch URL in place.
    ///
    /// For a plain [`Fetch`](Self::Fetch), rewrites its URLs. For a
    /// [`Chain`](Self::Chain), rewrites URLs in every
    /// [`PayloadCandidate::Fetch`]. [`NoPayload`](Self::NoPayload) and
    /// non-fetch candidates are unchanged.
    pub fn rewrite_fetch_urls(&mut self, mut rewrite: impl FnMut(&mut String)) {
        match self {
            Self::Fetch { urls } => {
                for url in urls {
                    rewrite(url);
                }
            }
            Self::NoPayload => {}
            Self::Chain { candidates } => {
                for candidate in candidates {
                    if let PayloadCandidate::Fetch { urls } = candidate {
                        for url in urls {
                            rewrite(url);
                        }
                    }
                }
            }
        }
    }

    /// Reports whether this producer intentionally carries no payload.
    #[must_use]
    pub fn is_no_payload(&self) -> bool {
        matches!(self, Self::NoPayload)
    }
}

/// How a source's primary executable is named in the sandbox payload.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ExecutableName {
    /// Keep the name the upstream archive or download serves.
    #[default]
    Upstream,
    /// Rename the primary executable to the tool id, so the content-map key,
    /// the on-disk relative path and the recorded exec path agree.
    Canonical,
}

/// Per-source archive extraction policy.
///
/// Declared on the descriptor each provider returns and applied once per
/// source by the process phase. `strip_components` applies to archive sources
/// only; a binary download has no members to strip.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArchiveLayout {
    /// Leading path components dropped from every archive member.
    pub strip_components: u8,
    /// Naming policy for the primary executable.
    pub executable: ExecutableName,
}

impl ArchiveLayout {
    /// The policy that preserves an archive as published: no stripping and
    /// the upstream executable name.
    #[must_use]
    pub const fn none() -> Self {
        Self { strip_components: 0, executable: ExecutableName::Upstream }
    }
}

/// One resolved source after phase 1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSource {
    /// OS target label (e.g. `"linux"`, `"macos"`, `"windows"`).
    pub os: String,
    /// CPU architecture label the source's artifact is built for —
    /// `"x86_64"` or `"aarch64"`.
    ///
    /// Carried but not yet used in content-map keys (arch key segments land
    /// with the ffmpeg macOS chain). Sources publishing one universal
    /// artifact per OS (yt-dlp's universal macOS binary) label the host
    /// architecture via [`host_arch_label`].
    pub arch: String,
    /// How phase 2 produces bytes for this source.
    pub producer: SourceProducer,
    /// Expected byte size, if known from the prefetch probe.
    pub expected_size: Option<u64>,
    /// Optional soft upper bound for expected byte size, set from provider
    /// definitions. Used as a fallback estimate when the prefetch probe fails.
    pub size_hint_bytes: Option<u64>,
    /// Resolved identity of the bytes this source serves, when its URL is not
    /// itself one — a permalink that redirects to a versioned download whose
    /// build changes upstream, or a `latest` alias whose fixed path has its
    /// asset replaced upstream. The content cache keys on it (the URL plus this
    /// value, joined by `content_cache_key`), so cached bytes are only reused
    /// for the identity they were fetched under.
    ///
    /// `None` for a version-specific URL, whose URL is its identity. The
    /// identity is per source, not per candidate: it covers every URL that
    /// source names, while the cache key stays per URL, so a source's two
    /// permalink candidates keep distinct keys. A source that chains a
    /// versioned candidate behind its permalinks therefore also keys that
    /// candidate by the identity, which is harmless — a versioned URL is only
    /// re-fetched, never served a payload belonging to another build.
    pub identity: Option<String>,
    /// Archive extraction and executable-naming policy for this source.
    pub layout: ArchiveLayout,
}

/// Returns the architecture label for sources that publish one universal
/// artifact per OS.
///
/// Returns `"aarch64"` on ARM hosts and `"x86_64"` on `x86_64` hosts. Hosts
/// outside the two architectures the managed tools publish builds for
/// resolve `"x86_64"` — the widest-coverage build — rather than inventing a
/// label no release carries; such a host fails at fetch with a clear
/// download error instead of a fabricated arch at resolve.
#[must_use]
pub fn host_arch_label() -> String {
    match std::env::consts::ARCH {
        "aarch64" => "aarch64".to_string(),
        _ => "x86_64".to_string(),
    }
}

/// Phase 1 output: everything needed for phase 2.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedToolFetch {
    /// Logical tool identifier.
    pub tool_id: String,
    /// Per-platform source descriptors.
    pub sources: Vec<ResolvedSource>,
}

/// Phase 2 output: bytes of one resolved source.
#[derive(Debug, Clone)]
pub struct DownloadedSource {
    /// OS target label.
    pub os: String,
    /// CPU architecture label the source's artifact is built for —
    /// `"x86_64"` or `"aarch64"`.
    ///
    /// Carried through fetch so phase 3 can build arch-segmented content
    /// keys for dual-arch OS slots (see [`process_tool_sources`]) and pick
    /// the host-arch payload for the OS-keyed executable path.
    pub arch: String,
    /// The producer that created these bytes (preserved from phase 1).
    pub producer: SourceProducer,
    /// Raw bytes of the payload.
    pub bytes: bytes::Bytes,
    /// Expected byte size, if known.
    pub expected_size: Option<u64>,
    /// The URL the bytes actually came from, when this source was fetched
    /// over HTTP: the final URL after redirects, so a permalink fetch
    /// reports the versioned download URL it resolved to. Cache-served
    /// entries carry the requested candidate URL — the cached bytes' redirect
    /// provenance is not retained, and the identity segment a content-cache
    /// key may carry is not part of a URL.
    pub actual_url: Option<String>,
    /// Archive extraction and executable-naming policy, preserved from the
    /// resolved source so phase 3 applies it exactly once.
    pub layout: ArchiveLayout,
}

/// Phase 2 output: all downloaded or generated bytes for one tool.
#[derive(Debug, Clone)]
pub struct DownloadedSources {
    /// Logical tool identifier.
    pub tool_id: String,
    /// Per-platform source bytes.
    pub entries: Vec<DownloadedSource>,
    /// Number of sources that were served from the download cache
    /// (not fetched from the network).
    pub cached_count: usize,
    /// Per-candidate misses that a later chain member covered, in fetch
    /// order. Each entry names the tool, OS, arch, the skipped candidate, and
    /// the source that served instead. These are informational and do not mark
    /// a sync as warned.
    pub notices: Vec<String>,
    /// Real warnings from source resolution.
    pub warnings: Vec<String>,
}

/// Result of processing a single source: content map and executable path.
#[derive(Debug, Clone)]
pub struct ProcessedSource {
    /// Content map entries (os/path → hash).
    pub content_map: BTreeMap<String, String>,
    /// SHA-256 of each stored blob, keyed exactly like [`Self::content_map`].
    ///
    /// The content map itself carries the CAS's BLAKE3 address, which a
    /// person cannot check with `sha256sum`; this parallel map is the
    /// verifiable digest the payload README records.
    pub asset_sha256: BTreeMap<String, String>,
    /// Executable path relative to the stored payload's root (the entry's
    /// path inside the payload, e.g. `bin/tool`).
    pub exec_path: String,
    /// Archive entries skipped because they were neither a plain file nor a
    /// directory (links, fifos, sockets, devices). TAR archives skip them at
    /// every `strip_components` value; ZIP archives skip them when it is
    /// nonzero. Zero for binary sources and for archives with no such entry;
    /// [`process_tool_sources`] turns the per-tool sum into one warning.
    pub skipped_archive_entries: usize,
}

/// Phase 3 output: final content map and per-OS executable paths for a tool.
#[derive(Debug, Clone)]
pub struct ProvisionResult {
    /// Content map: sandbox-relative path → CAS hash hex string.
    /// For archive formats the key is a trailing-slash directory entry
    /// (`{os}/`, or `{os}/{arch}/` for a dual-arch OS slot); for binary
    /// format it is a file-level entry (`{os}/{filename}`, arch-segmented
    /// the same way).
    pub content_map: BTreeMap<String, String>,
    /// Per-OS executable path (without OS prefix, e.g. `"sd-x86_64-linux"`).
    /// A dual-arch OS slot records the host-arch payload's path, prefixed
    /// with the arch segment (e.g. `"aarch64/ffmpeg"`), so the
    /// [`{os}/`-prefixed selector](super::helpers::build_os_conditional_selector)
    /// resolves to the payload's real location. Used by the preset layer to
    /// build the command template via
    /// [`build_os_conditional_selector`](super::helpers::build_os_conditional_selector).
    pub os_exec_paths: BTreeMap<String, String>,
    /// Non-fatal warnings from this tool's processing, in the same
    /// user-facing form as [`DownloadedSources::warnings`]. Today the only
    /// producer is skipped archive entries, reported once per tool.
    pub warnings: Vec<String>,
}

// ██████████████████████████████████████████████████████████████████████████████
// Per-tool dispatchers
// ██████████████████████████████████████████████████████████████████████████████

pub(crate) mod archive;
pub(crate) mod echo;
pub(crate) mod export;
pub(crate) mod fs;
pub(crate) mod import;
/// Dispatches to the correct per-tool source resolver.
pub(crate) mod sd;

// ██████████████████████████████████████████████████████████████████████████████
// Phase 1 — Resolve
// ██████████████████████████████████████████████████████████████████████████████

/// Resolves metadata and source descriptors for the given tool.
///
/// # Errors
///
/// Returns [`ConductorError`](crate::error::ConductorError) when the tool is
/// unknown.
#[cfg(feature = "tool-presets")]
#[expect(clippy::unused_async, reason = "public async entrypoint kept for pipeline callers")]
pub async fn resolve_tool_fetch(
    tool_id: &str,
) -> Result<ResolvedToolFetch, crate::error::ConductorError> {
    match tool_id {
        n if n.eq_ignore_ascii_case("sd") => Ok(sd::sources()),
        n if n.eq_ignore_ascii_case("echo") => Ok(echo::sources()),
        n if n.eq_ignore_ascii_case("archive") => Ok(archive::sources()),
        n if n.eq_ignore_ascii_case("export") => Ok(export::sources()),
        n if n.eq_ignore_ascii_case("fs") => Ok(fs::sources()),
        n if n.eq_ignore_ascii_case("import") => Ok(import::sources()),
        _ => Err(crate::error::ConductorError::Workflow(format!(
            "tool {tool_id}: no provider registered for resolution"
        ))),
    }
}

// ██████████████████████████████████████████████████████████████████████████████
// Phase 2 — Fetch
// ██████████████████████████████████████████████████████████████████████████████

/// Fetches bytes for every source in `fetch`.
///
/// URL sources are tried in order; the first HTTP 200 wins. A fetch with no
/// sources produces no entries: that is what a builtin tool resolves to, and it
/// is why the caller never has to special-case one. Uses `cache` for
/// deduplication of downloaded payloads.
///
/// Progress reporting: the per-chunk total combines already-completed sizes
/// (`agg_completed_bytes`) + the best lower bound for the current source
/// (Content-Length if available, otherwise `downloaded_so_far`) + expected
/// sizes for unstarted sources (`remaining_expected`).  After download,
/// [`DownloadedSource::expected_size`] is set to the actual byte count
/// (or `max(expected, actual)` if a HEAD-based estimate existed).
///
/// # Panics
///
/// Panics if the parallel fetch phase yields fewer results than there are
/// `SourceProducer::Fetch` entries, which indicates internal index accounting
/// rather than a caller error.
///
/// # Errors
///
/// Returns [`ConductorError`](crate::error::ConductorError) when all URL
/// candidates fail or I/O fails.
#[cfg(feature = "tool-presets")]
pub async fn fetch_tool_sources(
    fetch: &ResolvedToolFetch,
    cache: &crate::cache_user_level::UserLevelCache,
    domain: &str,
    progress_cb: Option<ProviderProgressCallback>,
    pool: &TaskPool,
) -> Result<DownloadedSources, crate::error::ConductorError> {
    fetch_tool_sources_with_resolver(fetch, cache, domain, progress_cb, pool, None).await
}

/// Fetches bytes for every source in `fetch`, resolving external chain
/// candidates through `resolver` when present.
///
/// This preserves the existing [`fetch_tool_sources`] behavior for plain
/// [`SourceProducer::Fetch`] sources and adds support for
/// [`SourceProducer::NoPayload`] and [`SourceProducer::Chain`].
///
/// # Errors
///
/// Returns [`ConductorError`](crate::error::ConductorError) when a source
/// cannot be resolved by any candidate.
///
/// # Panics
///
/// Panics if the internal parallel fetch result stream yields fewer items
/// than the source list, which indicates a bug in the collection logic.
#[cfg(feature = "tool-presets")]
#[expect(
    clippy::too_many_lines,
    reason = "the parallel futures' MultiItemBudget accounting must stay with the progress snapshots that read it"
)]
pub async fn fetch_tool_sources_with_resolver(
    fetch: &ResolvedToolFetch,
    cache: &crate::cache_user_level::UserLevelCache,
    domain: &str,
    progress_cb: Option<ProviderProgressCallback>,
    pool: &TaskPool,
    resolver: Option<&dyn PayloadStageResolver>,
) -> Result<DownloadedSources, crate::error::ConductorError> {
    let total = fetch.sources.len() as u64;

    let budget = Arc::new({
        let mut b = MultiItemBudget::with_capacity(fetch.sources.len());
        for src in &fetch.sources {
            let est = src.expected_size.or(src.size_hint_bytes).unwrap_or(0);
            b.add_item(est);
        }
        b
    });
    let completed_sources = Arc::new(AtomicU64::new(0));
    let measured_remaining = Arc::new(AtomicU64::new(total));

    if let Some(cb) = progress_cb.as_ref() {
        fire_progress(
            cb,
            ProviderPhase::Fetch,
            measured_progress_state(&measured_remaining),
            (0, total),
            &budget,
        );
    }

    let fetch_futures: Vec<_> = fetch
        .sources
        .iter()
        .enumerate()
        .map(|(idx, source)| {
            let producer = source.producer.clone();
            let tool_id = fetch.tool_id.clone();
            let os_label = source.os.clone();
            let arch_label = source.arch.clone();
            let identity = source.identity.clone();
            let expected_size = source.expected_size;
            let size_hint_bytes = source.size_hint_bytes;
            let cb = progress_cb.clone();
            let budget = budget.clone();
            let completed_sources = Arc::clone(&completed_sources);
            let measured_remaining = Arc::clone(&measured_remaining);
            async move {
                if pool.is_cancelled() {
                    return (
                        idx,
                        Err(crate::error::ConductorError::Workflow(format!(
                            "tool {tool_id}: fetch was cancelled"
                        ))),
                    );
                }
                let result = resolve_source_bytes(
                    &tool_id,
                    &os_label,
                    &arch_label,
                    &producer,
                    identity.as_deref(),
                    expected_size,
                    size_hint_bytes,
                    cache,
                    domain,
                    resolver,
                    &budget,
                    idx,
                    &completed_sources,
                    total,
                    &measured_remaining,
                    cb.as_ref(),
                )
                .await;
                (idx, result)
            }
        })
        .collect();

    let fetch_concurrency = pool.io_cap().unwrap_or(fetch_futures.len()).max(1);
    let mut fetch_results: Vec<(usize, Result<ResolvedSourceBytes, crate::error::ConductorError>)> =
        stream::iter(fetch_futures).buffer_unordered(fetch_concurrency).collect().await;
    fetch_results.sort_by_key(|(idx, _)| *idx);

    let mut entries = Vec::with_capacity(fetch.sources.len());
    let mut fetch_iter = fetch_results.into_iter().peekable();
    let mut total_cached: usize = 0;
    let mut notices: Vec<String> = Vec::new();
    let warnings: Vec<String> = Vec::new();

    for source in &fetch.sources {
        let (_, result) = fetch_iter.next().expect("parallel fetch result missing for source");
        let resolved_source = result?;
        if resolved_source.cached_hit {
            total_cached += 1;
        }
        let served_source = match resolved_source.actual_url.as_deref() {
            Some(url) => url
                .strip_prefix("generated://")
                .map_or_else(|| url.to_string(), |rest| format!("generated payload ({rest})")),
            None => "an unknown source".to_string(),
        };
        for failure in &resolved_source.failures {
            notices.push(format!(
                "tool {} os {} (arch {}): candidate not found ({failure}); served by {served_source}",
                fetch.tool_id, source.os, source.arch
            ));
        }
        let actual_size = resolved_source.bytes.len() as u64;
        entries.push(DownloadedSource {
            os: source.os.clone(),
            arch: source.arch.clone(),
            producer: source.producer.clone(),
            expected_size: source.expected_size.map(|s| s.max(actual_size)).or(Some(actual_size)),
            bytes: resolved_source.bytes.into(),
            actual_url: resolved_source.actual_url,
            layout: source.layout,
        });
        if let Some(cb) = progress_cb.as_ref() {
            fire_fetch_chunk_progress(
                cb,
                &completed_sources,
                total,
                &budget,
                measured_progress_state(&measured_remaining),
            );
        }
    }

    if let Some(cb) = progress_cb.as_ref() {
        fire_progress(
            cb,
            ProviderPhase::Fetch,
            ProviderProgressState::Finalizing,
            (completed_sources.load(Ordering::Acquire), total),
            &budget,
        );
    }

    Ok(DownloadedSources {
        tool_id: fetch.tool_id.clone(),
        entries,
        cached_count: total_cached,
        notices,
        warnings,
    })
}

#[cfg(feature = "tool-presets")]
#[derive(Debug, Clone)]
struct ResolvedSourceBytes {
    bytes: Vec<u8>,
    actual_url: Option<String>,
    cached_hit: bool,
    failures: Vec<String>,
}

#[cfg(feature = "tool-presets")]
struct FetchCandidateResult {
    bytes: Vec<u8>,
    actual_url: Option<String>,
    cached_hit: bool,
    failures: Vec<String>,
}

#[cfg(feature = "tool-presets")]
#[expect(
    clippy::too_many_arguments,
    reason = "pipeline plumbing passes per-source context explicitly"
)]
#[expect(
    clippy::too_many_lines,
    reason = "source-chain candidate handling stays in one match until Task 4/5 splits it by concern"
)]
async fn resolve_source_bytes(
    tool_id: &str,
    os_label: &str,
    arch_label: &str,
    producer: &SourceProducer,
    identity: Option<&str>,
    expected_size: Option<u64>,
    size_hint_bytes: Option<u64>,
    cache: &crate::cache_user_level::UserLevelCache,
    domain: &str,
    resolver: Option<&dyn PayloadStageResolver>,
    budget: &MultiItemBudget,
    item_idx: usize,
    completed_sources: &AtomicU64,
    total_sources: u64,
    measured_remaining: &AtomicU64,
    progress_cb: Option<&ProviderProgressCallback>,
) -> Result<ResolvedSourceBytes, crate::error::ConductorError> {
    match producer {
        SourceProducer::NoPayload => {
            finish_fetch_measured_work(
                measured_remaining,
                completed_sources,
                total_sources,
                budget,
                progress_cb,
            );
            Err(crate::error::ConductorError::Workflow(format!(
                "tool {tool_id} os {os_label} (arch {arch_label}): source producer is NoPayload (no bytes to fetch)"
            )))
        }
        SourceProducer::Fetch { urls } => {
            match resolve_fetch_candidate(
                urls,
                tool_id,
                os_label,
                identity,
                expected_size,
                size_hint_bytes,
                cache,
                domain,
                budget,
                item_idx,
                completed_sources,
                total_sources,
                measured_remaining,
                progress_cb,
            )
            .await
            {
                Ok(fetched) => {
                    completed_sources.fetch_add(1, Ordering::AcqRel);
                    if !fetched.cached_hit
                        && let Some(cb) = progress_cb
                    {
                        fire_fetch_chunk_progress(
                            cb,
                            completed_sources,
                            total_sources,
                            budget,
                            measured_progress_state(measured_remaining),
                        );
                    }
                    Ok(ResolvedSourceBytes {
                        bytes: fetched.bytes,
                        actual_url: fetched.actual_url,
                        cached_hit: fetched.cached_hit,
                        failures: fetched.failures,
                    })
                }
                Err(err) => {
                    finish_fetch_measured_work(
                        measured_remaining,
                        completed_sources,
                        total_sources,
                        budget,
                        progress_cb,
                    );
                    Err(err)
                }
            }
        }
        SourceProducer::Chain { candidates } => {
            if candidates.is_empty() {
                finish_fetch_measured_work(
                    measured_remaining,
                    completed_sources,
                    total_sources,
                    budget,
                    progress_cb,
                );
                return Err(crate::error::ConductorError::Workflow(format!(
                    "tool {tool_id} os {os_label} (arch {arch_label}): chain has no candidates"
                )));
            }
            let mut failures: Vec<String> = Vec::new();
            for candidate in candidates {
                match candidate {
                    PayloadCandidate::LocalFile { path } => match std::fs::read(path) {
                        Ok(bytes) => {
                            let size = bytes.len() as u64;
                            let (current_pos, _) = budget.snap(item_idx);
                            let new_total = current_pos.max(size);
                            budget.set_total(item_idx, new_total);
                            let remaining = new_total.saturating_sub(current_pos);
                            if remaining > 0 {
                                budget.advance(item_idx, remaining);
                            }
                            finish_fetch_measured_work(
                                measured_remaining,
                                completed_sources,
                                total_sources,
                                budget,
                                progress_cb,
                            );
                            completed_sources.fetch_add(1, Ordering::AcqRel);
                            return Ok(ResolvedSourceBytes {
                                bytes,
                                actual_url: Some(path.display().to_string()),
                                cached_hit: false,
                                failures,
                            });
                        }
                        Err(err) => {
                            failures.push(format!("{}: {err}", candidate.describe()));
                        }
                    },
                    PayloadCandidate::Fetch { urls } => {
                        match resolve_fetch_candidate(
                            urls,
                            tool_id,
                            os_label,
                            identity,
                            expected_size,
                            size_hint_bytes,
                            cache,
                            domain,
                            budget,
                            item_idx,
                            completed_sources,
                            total_sources,
                            measured_remaining,
                            progress_cb,
                        )
                        .await
                        {
                            Ok(fetched) => {
                                completed_sources.fetch_add(1, Ordering::AcqRel);
                                if !fetched.cached_hit
                                    && let Some(cb) = progress_cb
                                {
                                    fire_fetch_chunk_progress(
                                        cb,
                                        completed_sources,
                                        total_sources,
                                        budget,
                                        measured_progress_state(measured_remaining),
                                    );
                                }
                                let mut combined = failures;
                                combined.extend(fetched.failures);
                                return Ok(ResolvedSourceBytes {
                                    bytes: fetched.bytes,
                                    actual_url: fetched.actual_url,
                                    cached_hit: fetched.cached_hit,
                                    failures: combined,
                                });
                            }
                            Err(err) => {
                                failures.push(format!("{}: {err}", candidate.describe()));
                            }
                        }
                    }
                    PayloadCandidate::External { stage } => {
                        let Some(resolver) = resolver else {
                            failures.push(format!(
                                "{}: no resolver for external stage",
                                candidate.describe()
                            ));
                            continue;
                        };
                        match resolver.resolve(stage).await {
                            Ok(None) => {
                                failures.push(format!("{}: unavailable", candidate.describe()));
                            }
                            Ok(Some(result)) => {
                                let size = result.bytes.len() as u64;
                                let (current_pos, _) = budget.snap(item_idx);
                                let new_total = current_pos.max(size);
                                budget.set_total(item_idx, new_total);
                                let remaining = new_total.saturating_sub(current_pos);
                                if remaining > 0 {
                                    budget.advance(item_idx, remaining);
                                }
                                finish_fetch_measured_work(
                                    measured_remaining,
                                    completed_sources,
                                    total_sources,
                                    budget,
                                    progress_cb,
                                );
                                completed_sources.fetch_add(1, Ordering::AcqRel);
                                return Ok(ResolvedSourceBytes {
                                    bytes: result.bytes,
                                    actual_url: result.actual_url,
                                    cached_hit: result.cached,
                                    failures,
                                });
                            }
                            Err(err) => {
                                failures.push(format!("{}: {err}", candidate.describe()));
                            }
                        }
                    }
                }
            }
            finish_fetch_measured_work(
                measured_remaining,
                completed_sources,
                total_sources,
                budget,
                progress_cb,
            );
            let detail = if failures.is_empty() {
                "no candidates attempted".to_string()
            } else {
                failures
                    .iter()
                    .enumerate()
                    .map(|(i, failure)| format!("{}: {failure}", i + 1))
                    .collect::<Vec<_>>()
                    .join("; ")
            };
            Err(crate::error::ConductorError::Workflow(format!(
                "tool {tool_id} os {os_label} (arch {arch_label}): all payload candidates failed: {detail}"
            )))
        }
    }
}

#[cfg(feature = "tool-presets")]
#[expect(
    clippy::too_many_arguments,
    reason = "pipeline plumbing passes per-source context explicitly"
)]
async fn resolve_fetch_candidate(
    urls: &[String],
    tool_id: &str,
    os_label: &str,
    identity: Option<&str>,
    expected_size: Option<u64>,
    size_hint_bytes: Option<u64>,
    cache: &crate::cache_user_level::UserLevelCache,
    domain: &str,
    budget: &MultiItemBudget,
    item_idx: usize,
    completed_sources: &AtomicU64,
    total_sources: u64,
    measured_remaining: &AtomicU64,
    progress_cb: Option<&ProviderProgressCallback>,
) -> Result<FetchCandidateResult, crate::error::ConductorError> {
    let mut cache_hit = None;
    for url in urls {
        let key = content_cache_key(url, identity);
        if let Some(cached) = cache.lookup_bytes(domain, &key).await {
            cache.touch(domain, &key);
            cache_hit = Some((url.clone(), cached));
            break;
        }
    }

    if let Some((requested_url, cached)) = cache_hit {
        let size = cached.len() as u64;
        let (current_pos, _) = budget.snap(item_idx);
        let new_total = current_pos.max(size);
        budget.set_total(item_idx, new_total);
        let remaining = new_total.saturating_sub(current_pos);
        if remaining > 0 {
            budget.advance(item_idx, remaining);
        }
        finish_fetch_measured_work(
            measured_remaining,
            completed_sources,
            total_sources,
            budget,
            progress_cb,
        );
        return Ok(FetchCandidateResult {
            bytes: cached,
            actual_url: Some(requested_url),
            cached_hit: true,
            failures: Vec::new(),
        });
    }

    let (base_pos, _) = budget.snap(item_idx);
    let estimate = expected_size.or(size_hint_bytes).unwrap_or(0);
    budget.set_total(item_idx, base_pos.max(estimate));
    let fetched = fetch_bytes_from_candidates(
        urls,
        tool_id,
        os_label,
        identity,
        budget,
        item_idx,
        completed_sources,
        total_sources,
        measured_remaining,
        progress_cb,
    )
    .await?;
    finish_fetch_measured_work(
        measured_remaining,
        completed_sources,
        total_sources,
        budget,
        progress_cb,
    );
    cache.store_bytes(domain, &fetched.cache_key, &fetched.bytes).await;
    Ok(FetchCandidateResult {
        bytes: fetched.bytes,
        actual_url: fetched.final_url,
        cached_hit: false,
        failures: fetched
            .failures
            .into_iter()
            .map(|(url, cause)| format!("{cause} at {url}"))
            .collect(),
    })
}
/// Bytes served by one chain member, plus the members that failed first.
///
/// A chain that succeeds on a later member is not an error, but it is not
/// silent either: `failures` travels with the bytes so the caller can report
/// each covered candidate.
#[cfg(feature = "tool-presets")]
#[derive(Debug, Clone)]
struct FetchedBytes {
    /// The payload bytes the serving member produced.
    bytes: Vec<u8>,
    /// The key the download cache stores these bytes under — the serving
    /// candidate URL, plus the source's resolved identity when that URL is a
    /// moving permalink (see [`content_cache_key`]), since a later run
    /// replays the same candidate list under the identity it resolves.
    cache_key: String,
    /// The URL the bytes are attributed to. The final URL after redirects
    /// when the bytes came over HTTP — a permalink fetch reports the
    /// versioned download it resolved to. `Some` of the requested candidate
    /// URL when the caller served them from cache instead, whose redirect
    /// provenance is not retained. Never a content-cache key: the requested
    /// URL is reported unkeyed, so downstream URL parsing sees a URL.
    final_url: Option<String>,
    /// Candidates that failed before `cache_key` served, in chain order, as
    /// `(candidate url, cause)`. Empty when the first candidate served.
    failures: Vec<(String, String)>,
}

/// Downloads bytes from URL candidates (tried in order — one chain).
///
/// On success, returns a [`FetchedBytes`] naming the bytes, the candidate URL
/// that served them (keyed for the download cache by
/// [`content_cache_key`]: the URL, plus `identity` when the URL is a moving
/// permalink), the final URL after redirects when the bytes came over HTTP,
/// and every candidate that failed first. A cache-served source never reaches
/// this function: the caller reports the candidate as its actual URL, because
/// the cached bytes' redirect provenance is not retained.
///
/// `identity` is the source's resolved identity — what the bytes will be, when
/// a permalink's URL alone does not determine it. It is the same value the
/// caller's cache lookup keys with, so a stored payload is only ever found
/// again under the identity it was fetched for.
///
/// Each successfully-downloaded candidate is verified against its sibling
/// `{url}.sha256` when the endpoint serves one (see
/// [`verify_sha256_sibling`]); a mismatch fails that candidate and the next
/// chain member is tried. Every failure is logged at `warn`, and the returned
/// `failures` list is what lets the sync layer report a chain a later member
/// covered. Only chain exhaustion produces an error, and the error names
/// every endpoint with its per-candidate cause.
///
/// Advances the budget item per HTTP chunk and fires the progress callback
/// after each chunk, so the progress bar updates smoothly during large
/// downloads instead of freezing until the payload is fully received.
///
/// The item counter reported through the callback is the shared
/// completed-source count (monotone), not this source's own index — see
/// [`fire_fetch_chunk_progress`].
///
/// # HTTP client policy
///
/// Uses the process-wide shared client from [`crate::http::client`].
/// Connection pooling, TLS reuse, and DNS caching are managed centrally.
/// Do NOT create a [`reqwest::Client`] locally — always use the shared instance.
#[cfg(feature = "tool-presets")]
#[expect(
    clippy::too_many_arguments,
    reason = "pipeline plumbing passes per-source context explicitly"
)]
async fn fetch_bytes_from_candidates(
    urls: &[String],
    tool_id: &str,
    os_label: &str,
    identity: Option<&str>,
    budget: &MultiItemBudget,
    item_idx: usize,
    completed_sources: &AtomicU64,
    total_sources: u64,
    _measured_remaining: &AtomicU64,
    progress_cb: Option<&ProviderProgressCallback>,
) -> Result<FetchedBytes, crate::error::ConductorError> {
    use crate::error::ConductorError;
    use futures_util::StreamExt;

    let client = crate::http::client::shared_http_client()
        .map_err(|e| ConductorError::Workflow(format!("HTTP client unavailable: {e}")))?;

    // Per-candidate failure causes, kept in chain order so the exhaustion
    // error can name every endpoint the chain tried.
    let mut failures: Vec<(String, String)> = Vec::with_capacity(urls.len());
    // Bytes already advanced before this call (for example by a previous failed
    // chain candidate) plus bytes spent on failed URL attempts within this call.
    // The budget is per source and monotone, so totals/advances stay relative to
    // the existing position.
    let (base_pos, _) = budget.snap(item_idx);
    let mut spent_bytes: u64 = 0;

    for url in urls {
        let request = client.get(url);
        match crate::http::client::send_gated(client, request).await {
            Ok(response) if response.status().is_success() => {
                let final_url = response.url().to_string();
                let total_bytes = response.content_length();
                let mut buffer = Vec::new();
                let mut stream = response.bytes_stream();
                let mut download_error: Option<String> = None;
                while let Some(chunk_result) = stream.next().await {
                    match chunk_result {
                        Ok(chunk) => {
                            buffer.extend_from_slice(&chunk);
                            // Advance budget per-chunk so progress bar updates
                            // smoothly. Failed candidates' bytes stay counted
                            // (`spent_bytes`), keeping pos ≤ total monotone
                            // across chain members.
                            let current_estimate =
                                base_pos + spent_bytes + total_bytes.unwrap_or(buffer.len() as u64);
                            budget.set_total(item_idx, current_estimate.max(base_pos));
                            budget.advance(item_idx, chunk.len() as u64);
                            if let Some(cb) = progress_cb {
                                fire_fetch_chunk_progress(
                                    cb,
                                    completed_sources,
                                    total_sources,
                                    budget,
                                    ProviderProgressState::Active,
                                );
                            }
                        }
                        Err(e) => {
                            tracing::warn!(
                                "mid-stream download error for {url}: {e}; trying the next candidate"
                            );
                            download_error = Some(format!("download error: {e}"));
                            break;
                        }
                    }
                }
                // A mid-stream download error fails this candidate; try the
                // next chain member.
                if let Some(cause) = download_error {
                    spent_bytes += buffer.len() as u64;
                    failures.push((url.clone(), cause));
                    continue;
                }
                // The body is fully read; release the stream (and with it the
                // per-host gate permit it holds) before probing the checksum.
                // The probe is another gated request to the same host, so a
                // stream kept alive across it deadlocks once enough sources are
                // in flight to fill the host's slots.
                drop(stream);
                // Verify the serving endpoint's sibling .sha256 — the final
                // URL's, so a redirected permalink checks the versioned
                // download's checksum — when one is served; a mismatch fails
                // this candidate and falls through to the next chain member.
                if let Err(cause) = verify_sha256_sibling(client, &final_url, &buffer).await {
                    tracing::warn!("{url} failed verification: {cause}; trying the next candidate");
                    spent_bytes += buffer.len() as u64;
                    failures.push((url.clone(), cause));
                    continue;
                }
                // The stream ended and the checksum passed. The caller owns
                // measured-work completion so the next chain candidate can continue.
                return Ok(FetchedBytes {
                    bytes: buffer,
                    cache_key: content_cache_key(url, identity),
                    final_url: Some(final_url),
                    failures,
                });
            }
            Ok(response) => {
                tracing::warn!("HTTP {} for {}, skipping", response.status(), url);
                failures.push((url.clone(), format!("HTTP {}", response.status())));
            }
            Err(e) => {
                tracing::warn!("HTTP error for {url}: {e}, skipping");
                failures.push((url.clone(), format!("request failed: {e}")));
            }
        }
    }

    let endpoints = failures
        .iter()
        .map(|(url, cause)| format!("{url}: {cause}"))
        .collect::<Vec<_>>()
        .join("; ");
    Err(ConductorError::Workflow(format!(
        "tool {tool_id} os {os_label}: all sources exhausted: {endpoints}"
    )))
}

/// Verifies downloaded bytes against the serving endpoint's sibling
/// `{url}.sha256`.
///
/// `url` is the final URL the bytes came from (after redirects), so a
/// permalink-style candidate is checked against the versioned download's
/// checksum. An endpoint that does not serve a checksum (404/transport
/// error) or serves an unparseable one passes verification with a warning —
/// the checksum rule is "verify when served", never "require one". A served,
/// parseable checksum that does not match the bytes fails the candidate
/// that produced them.
///
/// # HTTP client policy
///
/// Uses the process-wide shared client from [`crate::http::client`] — the
/// caller passes the already-created shared instance.
#[cfg(feature = "tool-presets")]
async fn verify_sha256_sibling(
    client: &reqwest::Client,
    url: &str,
    bytes: &[u8],
) -> Result<(), String> {
    use sha2::Digest;
    // GitHub release assets (and their CDN redirects) never serve a sibling
    // `.sha256`, so probing them spends one wasted round-trip per download.
    // Gate on the serving host before issuing the checksum request; any
    // other host (martin-riedl, jellyfin, and hermetic test servers) is
    // still probed, since "verify when served" must keep working wherever a
    // checksum might appear.
    if !url_serves_checksum(url) {
        return Ok(());
    }
    let checksum_url = format!("{url}.sha256");
    // A short timeout: the checksum file is a few dozen bytes; an endpoint
    // that stalls on it is treated as not serving one.
    let response = match crate::http::client::send_gated(
        client,
        client.get(&checksum_url).timeout(std::time::Duration::from_secs(10)),
    )
    .await
    {
        Ok(response) if response.status().is_success() => response,
        _ => return Ok(()),
    };
    let body = response.text().await.unwrap_or_default();
    let Some(expected) = parse_sha256_checksum(&body) else {
        tracing::warn!("unparseable sha256 checksum at {checksum_url}; accepting {url} unverified");
        return Ok(());
    };
    let actual = format!("{:x}", sha2::Sha256::digest(bytes));
    if actual == expected { Ok(()) } else { Err(format!("sha256 mismatch with {checksum_url}")) }
}

/// Parses the first token of a `.sha256` body when it is a 64-hex-digit
/// SHA-256 digest (the `sha256sum` format's leading column, or a bare hex
/// digest). Returns `None` for anything else.
#[cfg(feature = "tool-presets")]
fn parse_sha256_checksum(body: &str) -> Option<String> {
    let token = body.split_whitespace().next()?;
    (token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit()))
        .then(|| token.to_ascii_lowercase())
}

/// Whether the URL's host is one known to serve a sibling `.sha256`.
///
/// GitHub release assets (web downloads and their
/// `objects.githubusercontent.com` redirects) never publish a `.sha256`, so
/// returning `false` for them skips the doomed checksum probe. Every other
/// host — martin-riedl, jellyfin, and hermetic test servers — is still
/// probed, because the checksum rule is "verify when served" and a test or
/// mirror may serve one.
#[cfg(feature = "tool-presets")]
fn url_serves_checksum(url: &str) -> bool {
    let host = url.split("//").nth(1).and_then(|rest| rest.split('/').next()).unwrap_or("");
    let host = host.strip_prefix("www.").unwrap_or(host).to_ascii_lowercase();
    !(host == "github.com"
        || host.ends_with(".github.com")
        || host == "objects.githubusercontent.com"
        || host.ends_with(".githubusercontent.com"))
}

// ██████████████████████████████████████████████████████████████████████████████
// Phase 3 — Process
// ██████████████████████████████████████████████████████████████████████████████

/// Processes downloaded sources: pack archives, import to CAS, build
/// content map and per-OS executable paths.
///
/// For archive formats (ZIP, tar.gz, tar.xz) each source is unpacked and
/// packed in one pass into a single uncompressed ZIP, then imported to CAS,
/// producing a single trailing-slash content-map key (`{os}/`, or
/// `{os}/{arch}/` for an OS label shared by two sources — a dual-arch slot).
/// For binary format the data is directly CAS-imported as a
/// file-level entry (`{os}/{filename}`, arch-segmented the same way).
///
/// Archive format is inferred from the URL extension.
///
/// # Progress behavior
///
/// ## Initial bar total is item count (intentional)
///
/// The progress bar is created with `total = total_process_items` (e.g., 6 for
/// 3 archive sources × 2 items each). Before the first source starts
/// processing, the byte-level aggregate is just the sum of initial totals.
/// The bar briefly shows the item count as the byte total — this is
/// intentional and unavoidable: the byte total can only be computed from the
/// actual payload sizes, which are known only when processing begins.
///
/// ## Total refining across sources (expected)
///
/// The aggregate byte total grows as each source is processed because each
/// source's budget items are added to the total when the source begins
/// processing. This is expected: the total is the sum of all processed bytes
/// across all sources, and it increases as more sources are accounted for.
/// The per-source estimate refines further after packing (from the
/// pre-extraction estimate to the actual payload content size), which is also
/// expected behavior documented in `estimate_uncompressed_size`.
///
/// ## Progress bar smoothness
///
/// Progress callbacks are threaded through `process_single_source` and
/// the packing helpers so that per-chunk callbacks fire while archive
/// members are unpacked and written to the payload. This gives the progress
/// bar smooth ~20Hz updates instead of freezing for seconds at a time during
/// the decompression of large archives (yt-dlp, ffmpeg, deno, rsgain).
///
/// The `fire_progress` helper function is the single push point for all
/// progress snapshots. It aggregates the budget state and dispatches it
/// through the provider's progress callback. Both the fetch and process
/// phases use this shared helper, so snapshot semantics stay consistent.
///
/// - **ZIP extraction**: each entry's `compressed_size()` from the ZIP
///   central directory is used as the position weight, so progress tracks
///   compressed bytes processed (input size). A callback fires after each
///   entry with cumulative compressed bytes as the position.
///
/// - **tar.gz / tar.xz extraction**: the compressed payload size is used
///   as the total, and a `CountingReader` tracks how many compressed
///   bytes have been consumed by the decoder. A callback fires after each
///   tar entry, and sub-entry callbacks fire every `SUB_ENTRY_CHUNK` (64
///   KiB) bytes consumed.
///
/// - **Binary sources**: a single callback fires after the source's measured
///   work (hashing on the CPU pool) is over; the CAS import that follows is
///   reported on the CAS phase.
///
/// - **Repacking (compress item)**: each member is written once into the
///   payload, and the sink fires sub-entry callbacks every `SUB_ENTRY_CHUNK`
///   bytes written, keeping the bar smooth during the pack phase.
///
/// The per-source item callback in the main loop below advances the item
/// counter once that source's measured work is over — the prefix shows
/// `{tool} [process] 1/3`, `2/3`, `3/3` — while the per-chunk unpack/pack
/// callbacks above smoothly fill the bytes bar. The CAS import is a separate
/// phase with its own bar, so it never delays the process count.
///
/// Progress reporting uses [`DownloadedSource::expected_size`] for the
/// aggregated byte total (falling back to `bytes.len()` when unset).  The
/// total accounts for both compressed input bytes read during unpacking and
/// payload bytes written during packing, keeping the progress bar smooth
/// through the full process pipeline.
///
/// [`MAX_LOOKAHEAD`] (16) bounds the number of concurrent prefetch probes
/// during phase 1 (resolve). `SUB_ENTRY_CHUNK` (64 KiB) controls the
/// minimum byte interval between sub-entry progress callbacks during
/// extraction/compression, preventing excessive callback overhead.
///
/// Duplicate `content_map` keys are rejected before they can overwrite one
/// another.
///
/// # Errors
///
/// Returns [`ConductorError`](crate::error::ConductorError) when extraction,
/// packing, or CAS import fails.
#[cfg(feature = "tool-presets")]
pub async fn process_tool_sources(
    downloaded: &DownloadedSources,
    cas: &impl mediapm_cas::CasApi,
    progress_cb: Option<ProviderProgressCallback>,
    pool: &TaskPool,
) -> Result<ProvisionResult, crate::error::ConductorError> {
    process_tool_sources_with_recorded_version(downloaded, cas, progress_cb, None, pool).await
}

/// [`process_tool_sources`] with the tool's canonical version recorded in the
/// payload README.
///
/// `recorded_version` is the version the sync writes to `state.json` for this
/// tool, after any fetch-observed correction. When given, the README's
/// provenance column prints it instead of each source's first declared
/// candidate: the declared candidate is not necessarily the one that served
/// the bytes, while the recorded version is what the state names.
///
/// # Errors
///
/// Returns [`ConductorError`](crate::error::ConductorError) when extraction,
/// packing, or CAS import fails.
#[cfg(feature = "tool-presets")]
pub async fn process_tool_sources_with_recorded_version(
    downloaded: &DownloadedSources,
    cas: &impl mediapm_cas::CasApi,
    progress_cb: Option<ProviderProgressCallback>,
    recorded_version: Option<&str>,
    pool: &TaskPool,
) -> Result<ProvisionResult, crate::error::ConductorError> {
    process_tool_sources_inner(downloaded, cas, progress_cb, recorded_version, pool).await
}

/// One source's share of the process-phase plan, in source order.
///
/// Computed once up front because both the concurrent pass and the ordered
/// merge need it.
#[cfg(feature = "tool-presets")]
struct SourcePlan {
    /// First budget item of this source.
    item_idx: usize,
    /// `2` for an archive (decompress + compress), `1` for a binary.
    item_count: usize,
    /// Whether this source's OS slot carries several architectures.
    is_dual_arch_slot: bool,
    /// Content-key prefix (`{os}` or `{os}/{arch}`).
    key_prefix: String,
    /// Detected archive format, `None` for a binary source.
    archive_format: Option<&'static str>,
    /// Binary payload file name (empty for archives).
    filename: String,
}

#[cfg(feature = "tool-presets")]
#[expect(
    clippy::too_many_lines,
    reason = "the resolve/fetch/process pipeline reads as one linear flow; splitting it hides the ordering"
)]
async fn process_tool_sources_inner(
    downloaded: &DownloadedSources,
    cas: &impl mediapm_cas::CasApi,
    progress_cb: Option<ProviderProgressCallback>,
    recorded_version: Option<&str>,
    pool: &TaskPool,
) -> Result<ProvisionResult, crate::error::ConductorError> {
    let mut content_map: BTreeMap<String, String> = BTreeMap::new();
    let mut os_exec_paths: BTreeMap<String, String> = BTreeMap::new();
    // Provenance for the payload README, gathered while each source is
    // processed: the stored blob's SHA-256 and the source's declared URL.
    let mut assets: BTreeMap<String, PayloadAsset> = BTreeMap::new();
    // Archive entries skipped across every source, summed so the tool gets
    // exactly one warning however many sources contributed.
    let mut skipped_archive_entries = 0usize;

    // OS labels carrying sources for MORE THAN ONE distinct architecture are
    // dual-arch slots (the ffmpeg macOS chain publishes an `aarch64` and an
    // `x86_64` payload): their content keys gain an arch segment —
    // `{os}/{arch}/` or `{os}/{arch}/{filename}` — so the two payloads never
    // collide. OS labels with a single source — or with several sources that
    // all share one architecture — keep the flat `{os}/...` shape, so no
    // existing tool's content-addressed keys churn. Several sources under one
    // OS label that all carry the SAME arch would resolve to identical flat
    // keys and are rejected outright rather than silently overwriting.
    let (os_entry_counts, os_arches) =
        collect_os_slot_arches(&downloaded.tool_id, &downloaded.entries)?;

    // Compute total items: archive sources get 2 items (decompress + compress),
    // binary sources get 1 item.
    let total_items: usize =
        downloaded.entries.iter().map(|e| if is_archive_source(e) { 2usize } else { 1usize }).sum();
    let mut budget = MultiItemBudget::with_capacity(total_items);
    for entry in &downloaded.entries {
        let is_archive = is_archive_source(entry);
        let initial_total = entry.expected_size.unwrap_or(entry.bytes.len() as u64);
        budget.add_item(initial_total); // item 0: decompress (or single binary item)
        if is_archive {
            let (archive_format, _) = resolve_format_and_filename(entry, &downloaded.tool_id);
            let compress_estimate = estimate_uncompressed_size(&entry.bytes, archive_format);
            budget.add_item(compress_estimate); // item 1: compress — starts at accurate estimate
        }
    }
    // Shared so the archive pack, which runs on the CPU pool, can carry its
    // progress callbacks in a `'static` closure.
    let budget = Arc::new(budget);
    let total_items_u64 = total_items as u64;
    // One shared count of finished budget items, guarded together with the
    // delivery of every snapshot. Concurrent sources each publish their
    // completions here, so every callback reports the same monotone aggregate
    // instead of a per-source scalar, and a slower source cannot deliver an
    // older count after a faster one.
    let completed_items = Arc::new(Mutex::new(0u64));
    // Sources that still do measured work (pack, hash, read). Each source
    // decrements it when its measured work ends; the last one flips the phase
    // to Finalizing while CAS imports and the payload README still run.
    let measured_remaining = Arc::new(AtomicU64::new(downloaded.entries.len() as u64));
    // The CAS-import phase has its own budget: one item per source, whose total
    // is the payload size once that is known. Keeping it beside the process
    // budget lets the import report real byte progress without growing (and
    // momentarily shrinking) the process bar's denominator.
    let mut cas_budget = MultiItemBudget::with_capacity(downloaded.entries.len());
    for _ in &downloaded.entries {
        cas_budget.add_item(0);
    }
    let cas_budget = Arc::new(cas_budget);
    // Sources whose import has not landed yet: the last landing flips the CAS
    // phase to Finalizing, exactly as `measured_remaining` does for the pack.
    let cas_remaining = Arc::new(AtomicU64::new(downloaded.entries.len() as u64));
    let cas_completed = Arc::new(Mutex::new(0u64));
    let total_sources_u64 = downloaded.entries.len() as u64;

    // Fire initial progress snapshot so the bar shows the byte aggregate
    // immediately, not just the item count from bar construction.
    if let Some(cb) = progress_cb.as_ref() {
        fire_progress(
            cb,
            ProviderPhase::Process,
            measured_progress_state(&measured_remaining),
            (0, total_items_u64),
            &budget,
        );
    }

    // Per-source plan in source order: the budget item offset, the item count,
    // and the content-key shape.
    let mut next_item_idx: usize = 0;
    let plans: Vec<SourcePlan> = downloaded
        .entries
        .iter()
        .map(|source| {
            let os_label = &source.os;
            let slot_size = os_entry_counts.get(os_label.as_str()).copied().unwrap_or(1);
            let distinct_arches = os_arches.get(os_label.as_str()).map_or(0, BTreeSet::len);
            let is_dual_arch_slot = slot_size > 1 && distinct_arches >= 2;
            // Content-key prefix: arch-segmented for dual-arch slots, flat
            // otherwise (see the `os_entry_counts` rule above).
            let key_prefix = if is_dual_arch_slot {
                format!("{os_label}/{}", source.arch)
            } else {
                os_label.clone()
            };
            let item_count = if is_archive_source(source) { 2usize } else { 1usize };
            let (archive_format, filename) =
                resolve_format_and_filename(source, &downloaded.tool_id);
            let plan = SourcePlan {
                item_idx: next_item_idx,
                item_count,
                is_dual_arch_slot,
                key_prefix,
                archive_format,
                filename,
            };
            next_item_idx += item_count;
            plan
        })
        .collect();

    // Process every source concurrently: each owns disjoint budget items, so
    // only the shared item counter and the byte aggregate are contended.
    // Results keep their source index and are merged below in source order, so
    // content maps, errors, and exec paths stay deterministic whatever the
    // completion order.
    let mut process_futures = Vec::with_capacity(downloaded.entries.len());
    for (index, (source, plan)) in downloaded.entries.iter().zip(&plans).enumerate() {
        let completed_items = Arc::clone(&completed_items);
        let measured_remaining = Arc::clone(&measured_remaining);
        let cas_remaining = Arc::clone(&cas_remaining);
        let cas_completed = Arc::clone(&cas_completed);
        // Bind shared views before the `async move` so the future captures
        // references instead of moving the budget and callback out of this
        // loop.
        let budget = &budget;
        let cas_budget = &cas_budget;
        let progress_cb = progress_cb.as_ref();
        process_futures.push(async move {
            // Source checkpoint: a cancelled pool fails fast instead of
            // decoding a source whose result will be discarded.
            if pool.is_cancelled() {
                return (
                    index,
                    Err(crate::error::ConductorError::Workflow(format!(
                        "tool {}: processing was cancelled",
                        downloaded.tool_id
                    ))),
                );
            }
            let result = process_single_source(
                source.bytes.clone(),
                plan.archive_format,
                &plan.key_prefix,
                &downloaded.tool_id,
                &plan.filename,
                source.layout,
                cas,
                budget,
                plan.item_idx,
                plan.item_count,
                pool,
                progress_cb,
                &completed_items,
                total_items_u64,
                &measured_remaining,
                cas_budget,
                index,
                &cas_completed,
                &cas_remaining,
                total_sources_u64,
            )
            .await;
            (index, result)
        });
    }
    let mut processed: Vec<(usize, Result<ProcessedSource, crate::error::ConductorError>)> =
        stream::iter(process_futures)
            .buffer_unordered(pool.io_cap().unwrap_or(downloaded.entries.len()).max(1))
            .collect()
            .await;
    processed.sort_by_key(|(index, _)| *index);

    // Merge in source index order: the first failing source in that order is
    // the one reported, and duplicate-key checks see sources in declaration
    // order.
    for ((source, plan), (_, result)) in downloaded.entries.iter().zip(&plans).zip(processed) {
        let os_label = &source.os;
        let is_dual_arch_slot = plan.is_dual_arch_slot;
        let processed = result?;

        skipped_archive_entries += processed.skipped_archive_entries;

        // The declared candidate is the fallback provenance: `actual_url` is
        // the post-redirect target on a network fetch but the requested URL
        // on a cache hit, so recording it would make cold and warm syncs
        // disagree about the README bytes (and therefore about the payload
        // identity). A caller that already knows the tool's canonical version
        // records that instead (see `process_tool_sources_with_recorded_version`);
        // otherwise the first candidate is the source's primary declaration.
        let declared_url = source.producer.first_declared_fetch_url();
        let declared_source = if let Some(url) = declared_url {
            let Some(parsed) = DeclaredSourceUrl::parse(url) else {
                return Err(crate::error::ConductorError::Workflow(format!(
                    "tool {}: source for '{}' declares an unparseable URL",
                    downloaded.tool_id, source.os
                )));
            };
            Some(parsed)
        } else {
            if recorded_version.is_none() {
                return Err(crate::error::ConductorError::Workflow(format!(
                    "tool {}: source for '{}' declares no URL and no recorded version was provided",
                    downloaded.tool_id, source.os
                )));
            }
            None
        };
        for (key, hash) in processed.content_map {
            if content_map.insert(key.clone(), hash).is_some() {
                return Err(crate::error::ConductorError::Workflow(format!(
                    "tool {}: duplicate content_map key '{key}' — two sources resolve to the \
                     same target (archive sources key on '{{os}}/' or '{{os}}/{{arch}}/', \
                     binary sources on '{{os}}/{{filename}}'); refusing to silently overwrite",
                    downloaded.tool_id
                )));
            }
            let Some(sha256) = processed.asset_sha256.get(&key).cloned() else {
                return Err(crate::error::ConductorError::Workflow(format!(
                    "tool {}: processed source produced no SHA-256 for '{key}'",
                    downloaded.tool_id
                )));
            };
            assets.insert(key, PayloadAsset { sha256, source: declared_source.clone() });
        }
        // The OS-keyed executable path stays os-keyed: a dual-arch slot
        // records only the host-arch payload (its exec path prefixed with
        // the arch segment, so the `{os}/`-prefixed selector resolves to
        // `{os}/{host_arch}/...`), and the non-host entry records nothing.
        // A single-source OS slot records the exec path unchanged.
        if !is_dual_arch_slot || source.arch == host_arch_label() {
            let exec_value = if is_dual_arch_slot {
                format!("{}/{}", source.arch, processed.exec_path)
            } else {
                processed.exec_path
            };
            os_exec_paths.insert(os_label.clone(), exec_value);
        }
    }

    // The README is written here, once, because this is the first point where
    // the complete content map is known: a source is processed on its own, so
    // building it per source could not list the other OS assets. It is written
    // before the map is returned so its own bytes are hashed and recorded like
    // every other payload entry. An empty map (a source-less builtin) gets no
    // README: it would turn an empty payload into a non-empty one.
    if !assets.is_empty() {
        let readme = render_payload_readme(
            &downloaded.tool_id,
            &ordered_readme_rows(&assets, recorded_version),
        );
        let hash = cas
            .put(bytes::Bytes::from(readme.into_bytes()))
            .await
            .map_err(crate::error::ConductorError::Cas)?;
        if content_map.insert(PAYLOAD_README_FILE_NAME.to_string(), hash.to_hex()).is_some() {
            return Err(crate::error::ConductorError::Workflow(format!(
                "tool {}: '{PAYLOAD_README_FILE_NAME}' is already a content-map key",
                downloaded.tool_id
            )));
        }
    }

    // Final snapshot: every source item and the payload README are durable, and
    // no measured work is left, so this snapshot is Finalizing by definition. No
    // source runs anymore, so the lock is uncontended here.
    if let Some(cb) = progress_cb.as_ref() {
        let items = *completed_items.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        debug_assert_eq!(items, total_items_u64, "every budget item completes on success");
        fire_progress(
            cb,
            ProviderPhase::Process,
            ProviderProgressState::Finalizing,
            (items, total_items_u64),
            &budget,
        );
    }

    let mut warnings = Vec::new();
    if skipped_archive_entries > 0 {
        warnings.push(format!(
            "tool {}: skipped {skipped_archive_entries} link or special archive entries",
            downloaded.tool_id
        ));
    }

    Ok(ProvisionResult { content_map, os_exec_paths, warnings })
}

/// Rank of an OS label in the payload README's platform matrix order.
#[cfg(feature = "tool-presets")]
fn payload_readme_os_rank(os: &str) -> usize {
    PAYLOAD_README_OS_ORDER
        .iter()
        .position(|known| *known == os)
        .unwrap_or(PAYLOAD_README_OS_ORDER.len())
}

/// Lowercase hex SHA-256 of `bytes`, hashed in bounded chunks.
///
/// Fixed-size windows keep the digest's working set independent of the payload
/// size, so a large binary source is never hashed as one monolithic call.
#[cfg(feature = "tool-presets")]
fn stream_sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    /// Bytes fed to the hasher per update.
    const HASH_CHUNK: usize = 64 * 1024;
    let mut hasher = sha2::Sha256::new();
    for chunk in bytes.chunks(HASH_CHUNK) {
        hasher.update(chunk);
    }
    format!("{:x}", hasher.finalize())
}

/// One asset row of the payload README.
#[derive(Debug, Clone)]
struct PayloadAsset {
    /// Lowercase hex SHA-256 of the stored blob.
    sha256: String,
    /// Declared source URL, already stripped of anything unsafe to persist.
    ///
    /// The README's fallback provenance: when the caller records the tool's
    /// canonical version, that version labels the row instead. `None` is
    /// allowed only when a recorded version is rendered instead of a declared
    /// source.
    source: Option<DeclaredSourceUrl>,
}

/// Orders the payload assets for the README: platform matrix order, then OS
/// label, then content-map path.
///
/// `recorded_version` labels every row when the tool's canonical version is
/// already known; otherwise a row keeps its source's declared URL.
///
/// The README is a pure function of its rows, so the order sources were
/// processed in must not reach it.
fn ordered_readme_rows<'a>(
    assets: &'a BTreeMap<String, PayloadAsset>,
    recorded_version: Option<&'a str>,
) -> Vec<PayloadReadmeRow<'a>> {
    let mut ordered: Vec<(&str, &PayloadAsset)> =
        assets.iter().map(|(path, asset)| (path.as_str(), asset)).collect();
    ordered.sort_by(|left, right| {
        fn os_label(path: &str) -> &str {
            path.split('/').next().unwrap_or("")
        }
        payload_readme_os_rank(os_label(left.0))
            .cmp(&payload_readme_os_rank(os_label(right.0)))
            .then_with(|| os_label(left.0).cmp(os_label(right.0)))
            .then_with(|| left.0.cmp(right.0))
    });
    ordered
        .into_iter()
        .map(|(path, asset)| PayloadReadmeRow {
            path,
            sha256: asset.sha256.as_str(),
            provenance: if let Some(version) = recorded_version {
                PayloadReadmeProvenance::RecordedVersion(version)
            } else {
                PayloadReadmeProvenance::DeclaredSource(
                    asset
                        .source
                        .as_ref()
                        .expect("declared source is required when no recorded version is rendered")
                        .as_str(),
                )
            },
        })
        .collect()
}

/// A source URL reduced to what is safe to persist: scheme, host, port and
/// path.
///
/// Only [`Self::parse`] constructs it, and that drops userinfo, query and
/// fragment, so a signed or session-bearing redirect target can never reach
/// the README. There is no raw-string variant: an unparseable URL is rejected
/// by the caller instead of being stored unchecked.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DeclaredSourceUrl(String);

impl DeclaredSourceUrl {
    /// Parses `raw` into `scheme://host[:port]/path`.
    ///
    /// Returns `None` for a URL without a host, which a declared tool source
    /// never is.
    fn parse(raw: &str) -> Option<Self> {
        let mut url = reqwest::Url::parse(raw).ok()?;
        url.set_username("").ok()?;
        url.set_password(None).ok()?;
        url.set_query(None);
        url.set_fragment(None);
        Some(Self(url.to_string()))
    }

    fn as_str(&self) -> &str {
        &self.0
    }
}

/// The per-OS-label source counts and the per-label set of architecture
/// labels, as computed by [`collect_os_slot_arches`].
#[cfg(feature = "tool-presets")]
type OsSlotArches<'a> = (BTreeMap<&'a str, usize>, BTreeMap<&'a str, BTreeSet<&'a str>>);

/// Counts sources and collects the distinct architectures per OS label,
/// rejecting any OS label that carries more than one source but fewer than
/// two distinct architectures.
///
/// An OS label with several sources all sharing one architecture would
/// resolve to identical flat content-map keys, silently overwriting one
/// another; refusing here names the tool and the offending label so the
/// configuration error is caught before any extraction. Returns the per-label
/// source count and the per-label set of architecture labels on success.
#[cfg(feature = "tool-presets")]
fn collect_os_slot_arches<'a>(
    tool_id: &str,
    entries: &'a [DownloadedSource],
) -> Result<OsSlotArches<'a>, crate::error::ConductorError> {
    let mut os_entry_counts: BTreeMap<&str, usize> = BTreeMap::new();
    let mut os_arches: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for entry in entries {
        *os_entry_counts.entry(entry.os.as_str()).or_default() += 1;
        os_arches.entry(entry.os.as_str()).or_default().insert(entry.arch.as_str());
    }
    for (os_label, count) in &os_entry_counts {
        let distinct_arches = os_arches.get(os_label).map_or(0, BTreeSet::len);
        if *count > 1 && distinct_arches < 2 {
            return Err(crate::error::ConductorError::Workflow(format!(
                "tool {tool_id}: OS label '{os_label}' has {count} sources but only \
                 {distinct_arches} distinct architecture(s); same-OS same-arch sources would \
                 collide on identical content-map keys. Either give each source a distinct \
                 architecture or a distinct OS label."
            )));
        }
    }
    Ok((os_entry_counts, os_arches))
}

/// Infers archive format from a URL's file extension.
///
/// Returns `Some(format)` for recognized archive extensions, or `None` for
/// binary payloads.
#[cfg(feature = "tool-presets")]
fn infer_archive_format(url: &str) -> Option<&'static str> {
    let url_path = url.split('?').next().unwrap_or(url);
    let filename = url_path.trim_end_matches('/').split('/').next_back().unwrap_or(url_path);
    if filename.ends_with(".tar.xz") {
        Some(ARCHIVE_TAR_XZ)
    } else if filename.ends_with(".tar.gz")
        || std::path::Path::new(filename)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("tgz"))
    {
        Some(ARCHIVE_TAR_GZ)
    } else if std::path::Path::new(filename)
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("zip"))
        || filename == "zip"
    {
        Some(ARCHIVE_ZIP)
    } else {
        // No recognized extension → binary (not an archive)
        None
    }
}

/// Detects an archive container from a payload's leading magic bytes.
///
/// Magic outranks the URL extension because a source may declare its
/// candidates in more than one container format: the ffmpeg macOS chain
/// advertises a martin-riedl `.zip` permalink first and a jellyfin `.tar.xz`
/// last, so the bytes that actually arrived are the only authoritative
/// statement of which container they are. A payload matching no magic is not
/// classified here; [`archive_format_of_entry`] then falls back to the served
/// URL, which keeps a declared-but-unrecognizable archive on the extraction
/// path (where it fails loudly) instead of importing it as an opaque binary.
#[cfg(feature = "tool-presets")]
fn infer_archive_format_from_bytes(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(&[0xfd, 0x37, 0x7a, 0x58, 0x5a, 0x00]) {
        Some(ARCHIVE_TAR_XZ)
    } else if bytes.starts_with(&[0x50, 0x4b, 0x03, 0x04])
        || bytes.starts_with(&[0x50, 0x4b, 0x05, 0x06])
        || bytes.starts_with(&[0x50, 0x4b, 0x07, 0x08])
    {
        Some(ARCHIVE_ZIP)
    } else if bytes.starts_with(&[0x1f, 0x8b]) {
        Some(ARCHIVE_TAR_GZ)
    } else {
        None
    }
}

/// Returns the URL that describes a downloaded source: the one its bytes came
/// from when the fetch recorded one, and the first declared candidate
/// otherwise.
///
/// `actual_url` is the post-redirect URL for a network fetch and the requested
/// candidate URL for a cache hit, so it names the chain member that served this
/// source rather than the chain's nominal head. Every fetch records it, so the
/// fallback arm is unreachable for entries this module produces; it exists so a
/// constructed entry without a served URL still resolves to something finite.
fn served_source_url(entry: &DownloadedSource) -> &str {
    if let Some(url) = entry.actual_url.as_deref() {
        return url;
    }
    entry.producer.first_declared_fetch_url().unwrap_or("")
}

/// Resolves one downloaded source's archive format.
///
/// The served bytes decide when they match a known container, and the served
/// URL's extension decides otherwise; see [`infer_archive_format_from_bytes`]
/// for why the bytes outrank the URL.
#[cfg(feature = "tool-presets")]
fn archive_format_of_entry(entry: &DownloadedSource) -> Option<&'static str> {
    infer_archive_format_from_bytes(&entry.bytes)
        .or_else(|| infer_archive_format(served_source_url(entry)))
}

/// Returns `true` if the source is an archive download.
///
/// Archive sources produce compressed payloads that require decompression
/// (e.g. `.zip`, `.tar.gz`, `.tar.xz`). Binary sources are used as-is. This is
/// [`archive_format_of_entry`] read as a boolean so the item budget and the
/// extraction decision cannot disagree about one source.
fn is_archive_source(entry: &DownloadedSource) -> bool {
    archive_format_of_entry(entry).is_some()
}

/// Resolves one downloaded source's archive format and binary filename.
///
/// Extracted from inline code in the per-source loop of `process_tool_sources`
/// to be reusable in budget setup (before the loop) and during processing. An
/// archive's filename is empty because `process_single_source` never uses it;
/// a binary payload's filename is the basename of the URL the payload came
/// from, so a chain member that serves under a name different from the
/// chain's first candidate still keys under the name that arrived. Query and
/// fragment are dropped before the basename is taken, matching how
/// [`infer_archive_format`] reads an extension out of the same URL. `tool_id`
/// is the fallback when the served URL names no path segment at all.
///
/// A binary source's filename, and therefore its `{os}/{filename}` content-map
/// key, can differ between a cold and a warm sync: [`served_source_url`]
/// prefers `actual_url`, which is the post-redirect URL after a network fetch
/// but the requested candidate URL on a cache hit. This is pre-existing
/// behavior; the payload README records the tool's canonical version when the
/// caller records one, else the first declared candidate, so the README bytes
/// stay cold/warm stable.
fn resolve_format_and_filename(
    entry: &DownloadedSource,
    tool_id: &str,
) -> (Option<&'static str>, String) {
    let fmt = archive_format_of_entry(entry);
    let fname = if fmt.is_some() {
        String::new()
    } else {
        let url = served_source_url(entry);
        let path = url.split(['?', '#']).next().unwrap_or(url);
        path.split('/').rfind(|segment| !segment.is_empty()).unwrap_or(tool_id).to_string()
    };
    (fmt, fname)
}

/// Reads an XZ variable-length integer from `data` at position `pos`.
///
/// Returns `None` on EOF or overflow. The XZ varint format uses little-endian
/// 7-bit groups with a continuation bit (bit 7 = 1 means more bytes follow).
fn read_xz_varint(data: &[u8], pos: &mut usize) -> Option<u64> {
    if *pos >= data.len() {
        return None;
    }
    let mut result = 0u64;
    let mut shift = 0;
    loop {
        let byte = *data.get(*pos)?;
        *pos += 1;
        result |= u64::from(byte & 0x7F) << shift;
        if byte & 0x80 == 0 {
            return Some(result);
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
}

/// Parses the XZ Stream Index to determine the total uncompressed size.
///
/// Returns `None` on any parse failure (falling back to compressed size).
fn parse_xz_index(bytes: &[u8]) -> Option<u64> {
    // Minimum: Stream Footer (12 bytes) + Index Indicator (1) + No Records
    // (1 varint for count = 0) + CRC32 (4) = 18 bytes
    if bytes.len() < 18 {
        return None;
    }

    // Parse Stream Footer (last 12 bytes)
    let footer = &bytes[bytes.len() - 12..];

    // Backward Size: bytes 4-7 (after CRC32 at 0-3), stored directly as
    // (index_size / 4 - 1) in the lower 24 bits (liblzma does NOT complement
    // despite the spec mentioning complementing).
    let backward_size_raw = u32::from_le_bytes([footer[4], footer[5], footer[6], footer[7]]);
    let backward_size = u64::from(backward_size_raw & 0x00FF_FFFF);

    // Index size in bytes = (backward_size + 1) * 4
    let index_size = (backward_size + 1) * 4;

    let index_start =
        bytes.len() - 12 - usize::try_from(index_size).expect("xz index size fits usize");

    if index_start >= bytes.len() {
        return None;
    }

    let index_data = &bytes[index_start..bytes.len() - 12];

    // Index Indicator: must be 0x00
    if index_data.is_empty() || index_data[0] != 0x00 {
        return None;
    }

    let mut pos: usize = 1;

    // Number of Records (varint)
    let num_records = read_xz_varint(index_data, &mut pos)?;

    let mut total_uncompressed = 0u64;
    for _ in 0..num_records {
        let _unpadded_size = read_xz_varint(index_data, &mut pos)?;
        let uncompressed_size = read_xz_varint(index_data, &mut pos)?;
        total_uncompressed = total_uncompressed.saturating_add(uncompressed_size);
    }

    Some(total_uncompressed)
}

/// Estimates the uncompressed size of archive bytes before packing.
///
/// For ZIP archives: reads central directory metadata and sums per-entry
/// uncompressed sizes for an accurate estimate.
/// For tar.gz archives: parses the gzip trailer ISIZE field (last 4 bytes,
/// little-endian u32) for the exact uncompressed size of single-member
/// gzip streams.
/// For tar.xz archives: parses the XZ Stream Index for the exact total
/// uncompressed size.
/// Returns 0 for non-archive (binary) formats.
fn estimate_uncompressed_size(bytes: &[u8], format: Option<&str>) -> u64 {
    match format {
        Some(ARCHIVE_ZIP) => {
            // Sum uncompressed sizes from ZIP central directory metadata.
            // This is fast — no decompression, just parsing the directory.
            let Ok(mut archive) = zip::ZipArchive::new(std::io::Cursor::new(bytes)) else {
                // Fall back to compressed size if ZIP metadata is corrupt.
                return bytes.len() as u64;
            };
            let mut total: u64 = 0;
            for i in 0..archive.len() {
                if let Ok(file) = archive.by_index(i) {
                    total = total.saturating_add(file.size());
                }
            }
            total
        }
        Some(ARCHIVE_TAR_GZ) => {
            // Parse gzip trailer ISIZE (last 4 bytes, little-endian u32)
            // for exact uncompressed size of single-member gzip streams.
            // RFC 1952: ISIZE is the size of original (uncompressed) data
            // modulo 2^32. For tool archives (<4 GiB decompressed) this is
            // exact. Multi-member gzip is rare for tool distributions;
            // fall back to compressed size if parsing fails or looks wrong.
            if bytes.len() >= 18 {
                // 10 header + 8 minimum data/trailer
                let isize_bytes = &bytes[bytes.len() - 4..];
                let isize = u64::from(u32::from_le_bytes([
                    isize_bytes[0],
                    isize_bytes[1],
                    isize_bytes[2],
                    isize_bytes[3],
                ]));
                // ISIZE wraps at 4 GiB. Zero means the original was a
                // multiple of 4 GiB — vanishingly unlikely for tool archives.
                // Use ISIZE when non-zero; it's always more accurate than
                // compressed size even for small payloads where ISIZE < len.
                if isize > 0 {
                    return isize;
                }
            }
            bytes.len() as u64
        }
        Some(ARCHIVE_TAR_XZ) => {
            // Parse XZ Stream Index for exact total uncompressed size.
            // This is metadata-only — no decompression required.
            parse_xz_index(bytes).unwrap_or({
                // Fallback: use compressed size if Index parsing fails.
                bytes.len() as u64
            })
        }
        Some(other) => {
            // Unknown archive format — no estimate available.
            tracing::warn!("unknown archive format {other}, cannot estimate uncompressed size");
            bytes.len() as u64
        }
        None => 0, // Binary — no compress phase.
    }
}

/// Processes one downloaded source: pack archives or import binaries to CAS.
///
/// For archive formats (ZIP, tar.gz, tar.xz): unpack and pack in one pass →
/// derive the executable from member names → CAS import → single
/// trailing-slash content key (`{os}/`).
/// Reports one fetch-phase progress update during a parallel download.
///
/// `items.0` is the count of sources **completed so far**, read from a shared
/// monotone counter — never the reporting source's own index. Under
/// `buffer_unordered` several sources download concurrently and finish out of
/// order, so a per-future index would make the rendered `{completed}/{total}`
/// prefix oscillate (e.g. `3/3` reported by the fastest source, then `1/3` by a
/// slower one still streaming).
///
/// The byte aggregate still comes from the shared [`MultiItemBudget`], so the
/// bar's fill keeps advancing smoothly while the item counter stays monotone.
///
/// # Arguments
///
/// * `cb` — progress sink; the provider's `[fch]` bar callback.
/// * `completed` — shared counter of finished sources (`Acquire` load).
/// * `total_sources` — total source count for this tool (constant per fetch).
/// * `budget` — shared byte budget for the current tool's sources.
///
/// # Side effects
///
/// Invokes `cb` once, synchronously, on the calling thread.
#[cfg(feature = "tool-presets")]
fn fire_fetch_chunk_progress(
    cb: &ProviderProgressCallback,
    completed: &AtomicU64,
    total_sources: u64,
    budget: &MultiItemBudget,
    state: ProviderProgressState,
) {
    fire_progress(
        cb,
        ProviderPhase::Fetch,
        state,
        (completed.load(Ordering::Acquire), total_sources),
        budget,
    );
}

/// The phase state implied by how many sources still do measured work.
///
/// Zero remaining means no further measured byte or item progress can arrive,
/// so the phase has entered finalization; anything else is still active. A
/// source's checksum verification runs while it is still counted as remaining,
/// so a bar in this state has final bytes, not an unfinished checksum.
#[cfg(feature = "tool-presets")]
fn measured_progress_state(measured_remaining: &AtomicU64) -> ProviderProgressState {
    if measured_remaining.load(Ordering::Acquire) == 0 {
        ProviderProgressState::Finalizing
    } else {
        ProviderProgressState::Active
    }
}

/// Marks one fetch source's measured work (download stream or cache lookup)
/// finished and reports the resulting state.
///
/// The last source to finish flips the phase to
/// [`ProviderProgressState::Finalizing`]: cache stores, result collection, and
/// sorting may still run, but no downloaded byte can arrive anymore. Every
/// decrement reports, so the bar also sees the final item/byte counts.
///
/// The download stream's checksum verification happens before this call, not
/// after it: a mismatch discards the candidate and retries the chain, so the
/// source's measured work is not over until one candidate passes. The cache
/// store for a fetched source runs after it. So the split is: bytes and items
/// are final once the stream ends, the checksum reads those final bytes, and
/// the store is finalization. `fetch_progress_monotonic_with_known_sizes`
/// asserts the final fetch snapshot is `Finalizing` at the full byte total.
#[cfg(feature = "tool-presets")]
fn finish_fetch_measured_work(
    measured_remaining: &AtomicU64,
    completed: &AtomicU64,
    total_sources: u64,
    budget: &MultiItemBudget,
    progress_cb: Option<&ProviderProgressCallback>,
) {
    let previous = measured_remaining.fetch_sub(1, Ordering::AcqRel);
    debug_assert!(previous > 0, "one fetch source finishes measured work exactly once");
    if let Some(cb) = progress_cb {
        // The state comes from this decrement's own result, never a later load:
        // a preempted thread could otherwise deliver `Active` after another
        // source already delivered `Finalizing`. A concurrent chunk report can
        // still load an older value than it delivers, but the bar is one-way
        // (`begin_finalizing` is a CAS and provision ignores Active), so the
        // last decrement must never report anything but Finalizing.
        let state = if previous == 1 {
            ProviderProgressState::Finalizing
        } else {
            ProviderProgressState::Active
        };
        fire_progress(
            cb,
            ProviderPhase::Fetch,
            state,
            (completed.load(Ordering::Acquire), total_sources),
            budget,
        );
    }
}

///
/// Fires a progress callback with the current budget aggregate.
///
/// Extracted as a shared helper to prevent forgetting to push progress
/// updates to the bar (historical regression cause).
#[cfg(feature = "tool-presets")]
fn fire_progress(
    cb: &ProviderProgressCallback,
    phase: ProviderPhase,
    state: ProviderProgressState,
    items: (u64, u64),
    budget: &MultiItemBudget,
) {
    let bytes = budget.aggregate();
    cb(ProviderProgressSnapshot { phase, state, items, bytes });
}

/// Streams a packed payload file into CAS, hashing the same bytes on the way.
///
/// Returns the CAS address and the payload's lowercase hex SHA-256. The file is
/// read asynchronously and never buffered whole, so a large tool archive is not
/// held in memory. `on_bytes` runs after every successful read with the number
/// of bytes the CAS writer just consumed, so a caller can account the import as
/// it happens instead of only when it lands.
async fn stream_payload_into_cas(
    packed: &PackedArchive,
    cas: &impl mediapm_cas::CasApi,
    on_bytes: &(dyn Fn(u64) + Sync),
) -> Result<(mediapm_cas::Hash, String), crate::error::ConductorError> {
    use crate::error::ConductorError;

    let payload_path = packed.payload_path();
    let payload_file = tokio::fs::File::open(&payload_path)
        .await
        .map_err(|source| ConductorError::io("open payload file", &payload_path, source))?;
    let tee = Sha256Tee::new(payload_file);
    let mut reader = CasProgressReader { inner: tee, on_bytes };
    let hash = cas.put_stream(&mut reader).await.map_err(ConductorError::Cas)?;
    let CasProgressReader { inner: tee, .. } = reader;
    Ok((hash, tee.finish_hex()))
}

/// A reader that reports how many bytes the CAS import consumed after each
/// successful read.
///
/// The callback runs only once the bytes were handed to the CAS writer, never
/// for a read that failed or is still pending, so a bar fed from it can never
/// claim more than the import took.
struct CasProgressReader<'a, R> {
    inner: R,
    on_bytes: &'a (dyn Fn(u64) + Sync),
}

impl<R: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for CasProgressReader<'_, R> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let result = std::pin::Pin::new(&mut this.inner).poll_read(cx, buf);
        if let std::task::Poll::Ready(Ok(())) = &result {
            let read = (buf.filled().len() - before) as u64;
            if read > 0 {
                (this.on_bytes)(read);
            }
        }
        result
    }
}

/// Records `items` completed Process-phase items and delivers one snapshot.
///
/// The counter and the callback run under one lock: concurrent sources finish
/// out of order, and incrementing outside the lock would let a slower source
/// deliver a lower count after a faster one. Every function that mutates the
/// completed count keeps that lock while it delivers its snapshot
/// ([`finish_process_measured_work`] included); byte-only updates pass
/// `items = 0`.
///
/// A process item is counted once its measured work (pack, hash, read) is over,
/// never while it is still being produced: the tally is a statement about work
/// this phase did, not about estimated progress. The CAS import that follows is
/// reported on its own phase, so it neither advances nor holds back this count.
fn report_process_progress(
    completed: &Mutex<u64>,
    items: u64,
    progress_cb: Option<&ProviderProgressCallback>,
    total_items: u64,
    budget: &MultiItemBudget,
    measured_remaining: &AtomicU64,
) {
    let mut done = completed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    *done += items;
    if let Some(cb) = progress_cb {
        fire_progress(
            cb,
            ProviderPhase::Process,
            measured_progress_state(measured_remaining),
            (*done, total_items),
            budget,
        );
    }
}

/// Records one source's completed items and marks its measured work (pack,
/// hash, read) finished, delivering a single snapshot.
///
/// The item advance and the remaining count move under the same lock as the
/// callback, so the last source reports `Finalizing` with the complete tally in
/// one frame instead of an `Active` frame at the total followed by a
/// `Finalizing` one. Non-final sources report `Active` with their new count.
///
/// [`ProviderProgressState::Finalizing`] means the remaining CAS imports, the
/// payload README put, and the result merge run on other phases or off the
/// bar: no measured byte or item progress can arrive anymore.
fn finish_process_measured_work(
    measured_remaining: &AtomicU64,
    completed: &Mutex<u64>,
    items: u64,
    progress_cb: Option<&ProviderProgressCallback>,
    total_items: u64,
    budget: &MultiItemBudget,
) {
    let mut done = completed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    *done += items;
    let previous = measured_remaining.fetch_sub(1, Ordering::AcqRel);
    debug_assert!(previous > 0, "one process source finishes measured work exactly once");
    if let Some(cb) = progress_cb {
        fire_progress(
            cb,
            ProviderPhase::Process,
            measured_progress_state(measured_remaining),
            (*done, total_items),
            budget,
        );
    }
}

/// Records `amount` CAS-import bytes as the store consumed them.
///
/// The budget item is advanced first, so the snapshot a caller relays always
/// matches what was actually taken from the payload reader: a byte is never
/// counted before the CAS writer read it.
fn report_cas_bytes(
    budget: &MultiItemBudget,
    item_idx: usize,
    amount: u64,
    completed: &Mutex<u64>,
    total_sources: u64,
    progress_cb: Option<&ProviderProgressCallback>,
    remaining: &AtomicU64,
) {
    budget.advance(item_idx, amount);
    if let Some(cb) = progress_cb {
        let done = *completed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        fire_progress(
            cb,
            ProviderPhase::Cas,
            measured_progress_state(remaining),
            (done, total_sources),
            budget,
        );
    }
}

/// Announces a CAS import before its bytes move, so the phase bar opens on the
/// payload's real denominator instead of on zero.
fn begin_cas_item(
    budget: &MultiItemBudget,
    item_idx: usize,
    total_bytes: u64,
    completed: &Mutex<u64>,
    total_sources: u64,
    progress_cb: Option<&ProviderProgressCallback>,
    remaining: &AtomicU64,
) {
    budget.set_total(item_idx, total_bytes);
    if let Some(cb) = progress_cb {
        let done = *completed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        fire_progress(
            cb,
            ProviderPhase::Cas,
            measured_progress_state(remaining),
            (done, total_sources),
            budget,
        );
    }
}

/// Marks one source's payload landed in CAS.
///
/// The last landing flips the CAS phase to [`ProviderProgressState::Finalizing`]:
/// every byte is durable and only the payload README and the result merge may
/// still run.
fn finish_cas_item(
    completed: &Mutex<u64>,
    total_sources: u64,
    progress_cb: Option<&ProviderProgressCallback>,
    budget: &MultiItemBudget,
    remaining: &AtomicU64,
) {
    let mut done = completed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    *done += 1;
    let previous = remaining.fetch_sub(1, Ordering::AcqRel);
    debug_assert!(previous > 0, "one CAS source lands exactly once");
    if let Some(cb) = progress_cb {
        let state = if previous == 1 {
            ProviderProgressState::Finalizing
        } else {
            ProviderProgressState::Active
        };
        fire_progress(cb, ProviderPhase::Cas, state, (*done, total_sources), budget);
    }
}

/// Processes one downloaded source: pack archives or import binaries to CAS.
///
/// For archive formats (ZIP, tar.gz, tar.xz): unpack and pack in one pass →
/// derive the executable from member names → CAS import → single
/// trailing-slash content key (`{key_prefix}/`).
///
/// For binary format: CAS-import bytes directly using the given `filename`,
/// which is the basename of the URL the payload came from.
/// Returns file-level content key (`{key_prefix}/{filename}`).
///
/// `key_prefix` is the content-key prefix the caller computed for this
/// source: the OS label for a single-source OS slot, `{os}/{arch}` for a
/// dual-arch slot (see [`process_tool_sources`]).
///
/// # Budget item layout
///
/// Archive sources use 2 consecutive budget items (`item_idx` = decompress,
/// `item_idx + 1` = compress). Binary sources use 1 item (`item_idx`).
/// The caller must set `item_count` to 2 for archive sources, 1 for others.
///
/// # Progress callbacks
///
/// When `progress_cb` is `Some`, fires per-chunk callbacks during extraction
/// and compression so the progress bar updates smoothly instead of freezing
/// for seconds at a time. The `completed_items` counter and `total_items`
/// parameter let the caller report a monotone aggregate across concurrent
/// sources (the prefix counter); `pool` supplies the cancellation token and
/// the CPU workers binary hashing runs on.
#[cfg(feature = "tool-presets")]
#[expect(
    clippy::too_many_arguments,
    reason = "pipeline plumbing passes per-source context explicitly"
)]
#[expect(
    clippy::too_many_lines,
    reason = "the archive and binary arms share the per-item progress accounting; splitting them separates the callbacks from the budget they advance"
)]
async fn process_single_source(
    bytes: bytes::Bytes,
    archive_format: Option<&str>,
    key_prefix: &str,
    tool_id: &str,
    filename: &str,
    layout: ArchiveLayout,
    cas: &impl mediapm_cas::CasApi,
    budget: &MultiItemBudget,
    item_idx: usize,
    item_count: usize,
    pool: &TaskPool,
    progress_cb: Option<&ProviderProgressCallback>,
    completed_items: &Arc<Mutex<u64>>,
    total_items: u64,
    measured_remaining: &Arc<AtomicU64>,
    cas_budget: &MultiItemBudget,
    cas_item_idx: usize,
    cas_completed: &Mutex<u64>,
    cas_remaining: &AtomicU64,
    total_sources: u64,
) -> Result<ProcessedSource, crate::error::ConductorError> {
    use crate::error::ConductorError;

    if archive_format.is_some() {
        // ── Archive format ────────────────────────────────────────────
        debug_assert_eq!(item_count, 2, "archive sources must use 2 budget items");
        let total_compressed = bytes.len() as u64;
        let compress_idx = item_idx + 1;

        // Item 0: decompress — total = compressed size (input), pos updated
        // via local_cb.
        budget.set_total(item_idx, total_compressed);

        // The pack runs on the CPU pool so several archive sources can pack at
        // once: `buffer_unordered` polls their futures inline, so a
        // synchronous pack would let one poll run a whole archive before any
        // other source got a turn. The closure must be `'static`, so every
        // callback owns its share of the budget, the progress sink, and the
        // item counter through an `Arc`.
        let pack_control = PackControl::from_pool(pool);
        let pack_tool_id = tool_id.to_string();
        let pack_format = archive_format.map(str::to_string);
        let decompress_budget = budget.clone();
        let compress_budget = budget.clone();
        let decompress_items = Arc::clone(completed_items);
        let compress_items = Arc::clone(completed_items);
        let decompress_progress = progress_cb.cloned();
        let compress_progress = progress_cb.cloned();
        let pack_measured = Arc::clone(measured_remaining);
        let packed = pool
            .spawn_cpu(move || {
                let decompress_measured = Arc::clone(&pack_measured);
                let compress_measured = Arc::clone(&pack_measured);
                let decompress_wrapper = move |pos: u64| {
                    decompress_budget.set_pos(item_idx, pos);
                    report_process_progress(
                        &decompress_items,
                        0,
                        decompress_progress.as_ref(),
                        total_items,
                        &decompress_budget,
                        &decompress_measured,
                    );
                };
                let local_cb: Option<&dyn Fn(u64)> = Some(&decompress_wrapper);

                let compress_wrapper = move |pos: u64| {
                    // The content total is only known once the payload is written,
                    // so grow the pre-extraction estimate when it falls short
                    // before recording the position.
                    let (_, total) = compress_budget.snap(compress_idx);
                    if pos > total {
                        compress_budget.set_total(compress_idx, pos);
                    }
                    compress_budget.set_pos(compress_idx, pos);
                    // Bytes only: the items are counted once this source's
                    // measured work is over (see below), never while it is
                    // still packing.
                    report_process_progress(
                        &compress_items,
                        0,
                        compress_progress.as_ref(),
                        total_items,
                        &compress_budget,
                        &compress_measured,
                    );
                };
                let compress_cb: Option<&dyn Fn(u64)> = Some(&compress_wrapper);

                pack_archive(
                    &bytes,
                    pack_format.as_deref(),
                    layout,
                    &pack_tool_id,
                    local_cb,
                    compress_cb,
                    &pack_control,
                )
            })
            .wait()
            .await;
        let packed = match packed {
            crate::task_pool::TaskOutcome::Completed(result) => result?,
            crate::task_pool::TaskOutcome::Cancelled => {
                return Err(ConductorError::Workflow(format!(
                    "tool {tool_id}: archive processing was cancelled"
                )));
            }
            crate::task_pool::TaskOutcome::Panicked => {
                return Err(ConductorError::Workflow(format!(
                    "tool {tool_id}: archive processing panicked"
                )));
            }
        };
        // Ensure final pos = total (callbacks may already have set it).
        budget.set_pos(item_idx, total_compressed);
        // Item 1: compress — refine total to the bytes actually written.
        budget.set_total(compress_idx, packed.content_bytes);
        budget.set_pos(compress_idx, packed.content_bytes);
        // Both archive items are complete: the payload is packed. The CAS
        // import below is the next phase's work and does not move this count.
        // The last source to reach here flips the phase to Finalizing in the
        // same snapshot.
        finish_process_measured_work(
            measured_remaining,
            completed_items,
            2,
            progress_cb,
            total_items,
            budget,
        );

        let exec_path = match packed.exec_candidate.clone() {
            Some(found) => found,
            // A skipped entry may have been the executable itself. The bare
            // tool-id fallback below would then record a path that does not
            // exist, so the loss has to be loud when skipping caused it.
            None if packed.skipped_entries > 0 => {
                return Err(ConductorError::Workflow(format!(
                    "tool {tool_id}: executable '{tool_id}' not found after skipping \
                     {} link or special archive entries",
                    packed.skipped_entries
                )));
            }
            None => tool_id.to_string(),
        };
        let exec_path = canonical_exec_path(exec_path, tool_id, layout.executable);

        // The CAS imports the payload file, whose length includes the ZIP
        // container around the member bytes; the compress budget counts only
        // member content, so its total cannot size this phase's bar.
        let payload_path = packed.payload_path();
        let payload_bytes = tokio::fs::metadata(&payload_path)
            .await
            .map(|meta| meta.len())
            .map_err(|source| ConductorError::io("stat payload file", &payload_path, source))?;
        begin_cas_item(
            cas_budget,
            cas_item_idx,
            payload_bytes,
            cas_completed,
            total_sources,
            progress_cb,
            cas_remaining,
        );
        let on_bytes = |read: u64| {
            report_cas_bytes(
                cas_budget,
                cas_item_idx,
                read,
                cas_completed,
                total_sources,
                progress_cb,
                cas_remaining,
            );
        };
        let (hash, sha256) = stream_payload_into_cas(&packed, cas, &on_bytes).await?;
        finish_cas_item(cas_completed, total_sources, progress_cb, cas_budget, cas_remaining);
        let key = format!("{key_prefix}/");
        let mut cm = BTreeMap::new();
        cm.insert(key.clone(), hash.to_hex());
        let mut asset_sha256 = BTreeMap::new();
        asset_sha256.insert(key, sha256);
        Ok(ProcessedSource {
            content_map: cm,
            asset_sha256,
            exec_path,
            skipped_archive_entries: packed.skipped_entries,
        })
    } else {
        // ── Binary format ────────────────────────────────────────────
        debug_assert_eq!(item_count, 1, "binary sources must use 1 budget item");
        debug_assert_eq!(
            layout.strip_components, 0,
            "strip_components applies to archive sources only"
        );
        // CAS-import bytes directly. The filename is the URL basename, or the
        // tool id when the source declares `ExecutableName::Canonical`.
        let filename = canonical_binary_name(tool_id, filename, layout.executable);
        let cost = bytes.len() as u64;
        budget.set_total(item_idx, cost);
        budget.advance(item_idx, cost);
        // The source bytes are already owned (`Bytes`), so the CPU closure
        // takes them without a copy: the buffer, the hash, and the CAS payload
        // stay one allocation, and the hashing runs off the async thread.
        let owned = bytes;
        let (sha256, owned) =
            match pool.spawn_cpu(move || (stream_sha256_hex(&owned), owned)).wait().await {
                crate::task_pool::TaskOutcome::Completed(value) => value,
                crate::task_pool::TaskOutcome::Cancelled => {
                    return Err(ConductorError::Workflow(format!(
                        "tool {tool_id}: binary hashing was cancelled"
                    )));
                }
                crate::task_pool::TaskOutcome::Panicked => {
                    return Err(ConductorError::Workflow(format!(
                        "tool {tool_id}: binary hashing panicked"
                    )));
                }
            };
        // The hash is this source's measured work, so the process item is
        // complete before the CAS import starts; the last source to reach here
        // flips the phase to Finalizing in the same snapshot.
        finish_process_measured_work(
            measured_remaining,
            completed_items,
            1,
            progress_cb,
            total_items,
            budget,
        );
        begin_cas_item(
            cas_budget,
            cas_item_idx,
            cost,
            cas_completed,
            total_sources,
            progress_cb,
            cas_remaining,
        );
        let hash = cas.put(owned).await.map_err(ConductorError::Cas)?;
        // The bytes are durable only now, so the CAS item is counted at landing
        // rather than when the put started.
        cas_budget.set_pos(cas_item_idx, cost);
        finish_cas_item(cas_completed, total_sources, progress_cb, cas_budget, cas_remaining);
        let key = format!("{key_prefix}/{filename}");
        let mut cm = BTreeMap::new();
        cm.insert(key.clone(), hash.to_hex());
        let mut asset_sha256 = BTreeMap::new();
        asset_sha256.insert(key, sha256);
        Ok(ProcessedSource {
            content_map: cm,
            asset_sha256,
            exec_path: filename,
            skipped_archive_entries: 0,
        })
    }
}

// ---------------------------------------------------------------------------
// Archive extraction helpers
// ---------------------------------------------------------------------------

/// Tracks how many bytes have been consumed from a byte slice.
///
/// Used to report per-entry progress during tar.gz/xz extraction, where the
/// compressed-bytes-consumed count is the best available estimate of
/// extraction progress. The counters are atomic, matching the accounting
/// concurrent sources share, even though one reader is driven by one
/// sequential decoder.
///
/// `bytes_read` is shared by reference so the consuming code can read the
/// current value without owning the reader (which is deeply nested inside
/// decoder + tar archive wrappers). `progress_cb` fires sub-entry callbacks
/// every [`SUB_ENTRY_CHUNK`] bytes consumed.
struct CountingReader<'a> {
    cursor: std::io::Cursor<&'a [u8]>,
    bytes_read: &'a AtomicU64,
    last_cb_pos: AtomicU64,
    progress_cb: Option<&'a dyn Fn(u64)>,
}

impl Read for CountingReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.cursor.read(buf)?;
        let new = self.bytes_read.fetch_add(n as u64, Ordering::AcqRel) + n as u64;
        // Fire sub-entry callback at SUB_ENTRY_CHUNK boundaries.
        let last = self.last_cb_pos.load(Ordering::Acquire);
        if let Some(cb) = self.progress_cb
            && new - last >= SUB_ENTRY_CHUNK
        {
            self.last_cb_pos.store(new, Ordering::Release);
            cb(new);
        }
        Ok(n)
    }
}

/// Validates and rewrites archive member paths under a strip policy.
///
/// One state machine shared by the ZIP (every member known before writing)
/// and tar (streamed) extractors, so both formats apply identical guards:
/// a member shorter than the strip, a member with no path left, a second
/// top-level entry, and two file members collapsing onto one path.
struct StripPlanner {
    strip: usize,
    tool_id: String,
    roots: std::collections::BTreeSet<std::ffi::OsString>,
    files: std::collections::BTreeSet<std::path::PathBuf>,
}

impl StripPlanner {
    fn new(strip_components: u8, tool_id: &str) -> Self {
        Self {
            strip: usize::from(strip_components),
            tool_id: tool_id.to_string(),
            roots: std::collections::BTreeSet::new(),
            files: std::collections::BTreeSet::new(),
        }
    }

    /// Plans one member's destination.
    ///
    /// `Ok(None)` means the member is the stripped archive root directory and
    /// has nothing to extract. Only file members are collision-tracked: a
    /// directory entry adds no path of its own (it is the parent a file
    /// already creates), so a directory and a file at the same stripped path
    /// are left to the filesystem's own loud error rather than reported as a
    /// false collision.
    fn plan(
        &mut self,
        path: &std::path::Path,
        is_directory: bool,
    ) -> Result<Option<std::path::PathBuf>, crate::error::ConductorError> {
        use crate::error::ConductorError;

        let components = normal_components(path)?;
        let normalized: std::path::PathBuf = components.iter().collect();
        if self.strip == 0 {
            // No root guard at strip 0: a flat archive may hold many top-level
            // entries. File collisions are still tracked, because two members
            // that normalize to one path would otherwise become duplicate
            // payload entries.
            if !is_directory && !self.files.insert(normalized.clone()) {
                return Err(ConductorError::Workflow(format!(
                    "tool {}: two archive members collapse onto '{}' after stripping 0 component(s)",
                    self.tool_id,
                    normalized.display()
                )));
            }
            return Ok(Some(normalized));
        }
        if components.is_empty() {
            return Err(ConductorError::Workflow(format!(
                "tool {}: archive member '{}' has no path components",
                self.tool_id,
                path.display()
            )));
        }
        // The per-member guards run before the archive-shape guard: a member
        // that cannot be stripped names itself in the error, which is more
        // actionable than a count of top-level entries.
        if components.len() < self.strip {
            return Err(ConductorError::Workflow(format!(
                "tool {}: archive member '{}' has {} path component(s), fewer than \
                 strip_components = {}",
                self.tool_id,
                path.display(),
                components.len(),
                self.strip
            )));
        }
        if components.len() == self.strip {
            if is_directory {
                return Ok(None);
            }
            return Err(ConductorError::Workflow(format!(
                "tool {}: archive member '{}' has no path left after stripping {} component(s)",
                self.tool_id,
                path.display(),
                self.strip
            )));
        }
        let root = &components[0];
        if self.roots.insert(root.clone()) && self.roots.len() > 1 {
            return Err(ConductorError::Workflow(format!(
                "tool {}: archive has {} top-level entries; strip_components = {} requires a \
                 single top-level entry",
                self.tool_id,
                self.roots.len(),
                self.strip
            )));
        }
        let stripped: std::path::PathBuf = components[self.strip..].iter().collect();
        if !is_directory && !self.files.insert(stripped.clone()) {
            return Err(ConductorError::Workflow(format!(
                "tool {}: two archive members collapse onto '{}' after stripping {} component(s)",
                self.tool_id,
                stripped.display(),
                self.strip
            )));
        }
        Ok(Some(stripped))
    }
}

/// Upper bound on tar member bytes buffered ahead of the ordered writer.
///
/// The tar decoder is one sequential stream, so members are read in order and
/// handed to preparation workers; this cap keeps at most this many payload
/// bytes alive between the decoder and the writer. A member larger than the cap
/// is streamed by the writer at its turn instead of being buffered, so a huge
/// member costs one read chunk, not the cap. Each archive pipeline holds this
/// bound of its own; concurrent archive sources hold one each.
const TAR_LOOKAHEAD_BYTES: u64 = 64 * 1024 * 1024;

/// How long the ordered writer waits for a member before re-checking
/// cancellation.
const TAR_WRITE_POLL: std::time::Duration = std::time::Duration::from_millis(20);

/// One file member read from the sequential tar decoder, waiting for a worker.
struct TarWorkItem {
    /// Member index in file-member order.
    position: usize,
    /// Payload-relative destination.
    path: std::path::PathBuf,
    /// The member body.
    bytes: Vec<u8>,
    /// Bytes this member holds in the look-ahead budget.
    reserved: u64,
}

/// A member a preparation worker finished for the ordered writer.
struct TarPreparedMember {
    position: usize,
    path: std::path::PathBuf,
    /// Wire path rendered by the worker; the writer only commits it.
    wire: String,
    bytes: Vec<u8>,
    reserved: u64,
}

/// What a preparation worker sends the ordered writer.
enum TarWorkMessage {
    /// A member prepared at its position.
    Prepared(TarPreparedMember),
    /// A member failed; the run stops. The position is kept so the lowest
    /// failing member wins even when failures arrive out of order.
    Failed { position: usize, error: crate::error::ConductorError },
}

/// Test hook fired when a worker starts preparing one member.
///
/// Production passes `None`; the parallel-witness test installs a barrier so
/// two preparations must overlap before either can finish.
type TarPrepareHook<'a> = Option<&'a (dyn Fn(usize) + Sync)>;

/// The decoder's queue of members waiting for a preparation worker.
///
/// A hand-rolled queue rather than an `mpsc` receiver: `Receiver` is not
/// `Sync`, so several workers cannot share one, and a mutex held across a
/// blocking `recv` would serialize them.
struct TarWorkQueue {
    state: Mutex<TarWorkQueueState>,
    ready: std::sync::Condvar,
}

/// The mutable half of [`TarWorkQueue`].
struct TarWorkQueueState {
    items: std::collections::VecDeque<TarWorkItem>,
    closed: bool,
}

impl TarWorkQueue {
    fn new() -> Self {
        Self {
            state: Mutex::new(TarWorkQueueState {
                items: std::collections::VecDeque::new(),
                closed: false,
            }),
            ready: std::sync::Condvar::new(),
        }
    }

    /// Queues one member and wakes one worker.
    fn push(&self, item: TarWorkItem) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.items.push_back(item);
        drop(state);
        self.ready.notify_one();
    }

    /// Tells the workers no more members will arrive.
    fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.closed = true;
        drop(state);
        self.ready.notify_all();
    }

    /// Takes the next member, waiting for one; `None` once closed and empty.
    fn pop(&self) -> Option<TarWorkItem> {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if let Some(item) = state.items.pop_front() {
                return Some(item);
            }
            if state.closed {
                return None;
            }
            state = self.ready.wait(state).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }
}

/// Closes the work queue however the pipeline leaves, including by panic.
///
/// Without it an early return would leave the workers waiting on an empty
/// queue forever, and the thread scope would never join.
struct TarQueueClose<'a>(&'a TarWorkQueue);

impl Drop for TarQueueClose<'_> {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Runs one preparation worker until the queue closes or the run stops.
fn tar_prepare_worker(
    queue: &TarWorkQueue,
    sender: &std::sync::mpsc::Sender<TarWorkMessage>,
    stop: &AtomicBool,
    pool: &PackControl,
    tool_id: &str,
    prepare_hook: TarPrepareHook<'_>,
) {
    use crate::error::ConductorError;

    while let Some(item) = queue.pop() {
        if stop.load(Ordering::Acquire) || pool.is_cancelled() {
            return;
        }
        // The same process-wide gate ZIP decoders use: once archive sources
        // overlap, per-archive workers would otherwise multiply to sources x
        // cores threads. The slot is held only while preparing this member.
        let _slot = archive_worker_slots().acquire();
        let position = item.position;
        let reserved = item.reserved;
        let path = item.path;
        let bytes = item.bytes;
        // A panicking hook must not hang the scope: the catch reports it as a
        // member failure and stops the run.
        let prepared = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            if let Some(hook) = prepare_hook {
                hook(position);
            }
            let wire = wire_path(&path);
            TarPreparedMember { position, path, wire, bytes, reserved }
        }));
        if let Ok(member) = prepared {
            if sender.send(TarWorkMessage::Prepared(member)).is_err() {
                return;
            }
        } else {
            let _ = sender.send(TarWorkMessage::Failed {
                position,
                error: ConductorError::Workflow(format!(
                    "tool {tool_id}: tar member preparation panicked at member {position}"
                )),
            });
            return;
        }
    }
}

/// The ordered sink: commits prepared members to the payload in archive order.
///
/// Progress and the executable candidate are decided here, in member order, so
/// out-of-order preparation can never reorder the payload or move the progress
/// position backwards.
struct TarWriter<'a> {
    receiver: &'a std::sync::mpsc::Receiver<TarWorkMessage>,
    /// The preparation queue, closed before a failure drain.
    ///
    /// A parked worker keeps its sender alive until the queue closes, so the
    /// drain would otherwise wait forever for a disconnect that only the
    /// scope body's [`TarQueueClose`] can cause.
    queue: &'a TarWorkQueue,
    /// Prepared members that arrived before their turn.
    pending: BTreeMap<usize, TarPreparedMember>,
    /// Next member position to write.
    next_write: usize,
    /// Bytes held by members read but not written yet.
    in_flight: u64,
    /// Look-ahead bound.
    capacity: u64,
    stop: &'a AtomicBool,
    /// Lowest-position failure seen, so an out-of-order worker failure never
    /// masks an earlier member's error (the ZIP writer keeps the same rule).
    lowest_error: Option<(usize, crate::error::ConductorError)>,
    tool_id: &'a str,
}

impl TarWriter<'_> {
    /// Blocks for one message, parks it, and writes whatever became ready.
    fn receive_one(
        &mut self,
        sink: &mut PayloadSink<'_>,
        pool: &PackControl,
    ) -> Result<(), crate::error::ConductorError> {
        let message = loop {
            match self.receiver.recv_timeout(TAR_WRITE_POLL) {
                Ok(message) => break message,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => self.check_running(pool)?,
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(self.cancelled());
                }
            }
        };
        match message {
            TarWorkMessage::Prepared(member) => {
                self.pending.insert(member.position, member);
                self.write_ready(sink, pool)
            }
            TarWorkMessage::Failed { position, error } => {
                self.stop.store(true, Ordering::Release);
                self.record_failure(position, error);
                // Release a worker parked on an empty queue first: it holds a
                // sender, and the drain below ends only when the channel
                // disconnects, which happens once every worker has left.
                self.queue.close();
                self.drain_after_stop();
                Err(self.lowest_error.take().expect("a failure was recorded above").1)
            }
        }
    }

    /// Records a worker failure, keeping the lowest member position.
    fn record_failure(&mut self, position: usize, error: crate::error::ConductorError) {
        if self.lowest_error.as_ref().is_none_or(|(lowest, _)| position < *lowest) {
            self.lowest_error = Some((position, error));
        }
    }

    /// Drains the remaining worker messages after a stop so a failure at a
    /// lower position than the one that stopped the run is still reported.
    fn drain_after_stop(&mut self) {
        loop {
            match self.receiver.recv_timeout(TAR_WRITE_POLL) {
                Ok(TarWorkMessage::Failed { position, error }) => {
                    self.record_failure(position, error);
                }
                Ok(TarWorkMessage::Prepared(_))
                | Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
    }

    /// Writes every prepared member that is next in order.
    fn write_ready(
        &mut self,
        sink: &mut PayloadSink<'_>,
        pool: &PackControl,
    ) -> Result<(), crate::error::ConductorError> {
        loop {
            // A cancelled or stopped run must not commit more pending members
            // first; this is the writer's per-member checkpoint.
            if pool.is_cancelled() || self.stop.load(Ordering::Acquire) {
                return Err(self.cancelled());
            }
            let Some(member) = self.pending.remove(&self.next_write) else {
                return Ok(());
            };
            let written = sink.start_file_with_wire(&member.path, member.wire).and_then(|()| {
                for chunk in member.bytes.chunks(read_chunk_len()) {
                    sink.write_chunk(chunk)?;
                }
                Ok(())
            });
            if let Err(error) = written {
                // Wake the preparation workers: without this they drain the
                // queue before the scope can join them.
                self.stop.store(true, Ordering::Release);
                return Err(error);
            }
            // The decoder reserved exactly what the member holds.
            self.in_flight -= member.reserved;
            self.next_write += 1;
        }
    }

    /// Reserves `want` look-ahead bytes, writing members until they fit.
    fn reserve(
        &mut self,
        sink: &mut PayloadSink<'_>,
        want: u64,
        pool: &PackControl,
    ) -> Result<(), crate::error::ConductorError> {
        while self.in_flight + want > self.capacity {
            self.check_running(pool)?;
            self.receive_one(sink, pool)?;
        }
        self.in_flight += want;
        Ok(())
    }

    /// Waits until every member before `position` is written.
    fn drain_until(
        &mut self,
        sink: &mut PayloadSink<'_>,
        position: usize,
        pool: &PackControl,
    ) -> Result<(), crate::error::ConductorError> {
        while self.next_write < position {
            self.check_running(pool)?;
            self.receive_one(sink, pool)?;
        }
        Ok(())
    }

    /// Waits until every member is written.
    fn finish(
        &mut self,
        sink: &mut PayloadSink<'_>,
        total: usize,
        pool: &PackControl,
    ) -> Result<(), crate::error::ConductorError> {
        while self.next_write < total {
            self.receive_one(sink, pool)?;
        }
        Ok(())
    }

    /// Fails when the run was cancelled or stopped.
    fn check_running(&self, pool: &PackControl) -> Result<(), crate::error::ConductorError> {
        if pool.is_cancelled() || self.stop.load(Ordering::Acquire) {
            return Err(self.cancelled());
        }
        Ok(())
    }

    fn cancelled(&self) -> crate::error::ConductorError {
        crate::error::ConductorError::Workflow(format!(
            "tool {}: archive processing was cancelled",
            self.tool_id
        ))
    }
}

/// Reads one member body, capped by the header's declared size.
///
/// The buffer is reserved up front at the declared size (which the look-ahead
/// admitted), so the body never grows past what the budget accounts for.
fn read_tar_member<R: Read>(
    entry: &mut tar::Entry<'_, R>,
    declared: u64,
    path: &std::path::Path,
    buffer: &mut [u8],
    pool: &PackControl,
    tool_id: &str,
) -> Result<Vec<u8>, crate::error::ConductorError> {
    use crate::error::ConductorError;

    let wanted = usize::try_from(declared).map_err(|_| {
        ConductorError::Workflow(format!(
            "tool {tool_id}: tar member '{}' declares {declared} bytes, more than this host can \
             address",
            path.display()
        ))
    })?;
    let mut bytes = Vec::new();
    if bytes.try_reserve_exact(wanted).is_err() {
        return Err(ConductorError::Workflow(format!(
            "tool {tool_id}: cannot allocate {declared} bytes for tar member '{}'",
            path.display()
        )));
    }
    let mut remaining = declared;
    while remaining > 0 {
        if pool.is_cancelled() {
            return Err(ConductorError::Workflow(format!(
                "tool {tool_id}: archive processing was cancelled"
            )));
        }
        let want = usize::try_from(remaining.min(buffer.len() as u64))
            .expect("a length bounded by the read buffer fits usize");
        let len = entry
            .read(&mut buffer[..want])
            .map_err(|e| ConductorError::io("read tar entry", path, e))?;
        if len == 0 {
            break;
        }
        bytes.extend_from_slice(&buffer[..len]);
        remaining -= len as u64;
    }
    Ok(bytes)
}

/// Streams tar entries into the payload while pipelining member preparation.
///
/// The decoder stays single and sequential ([`tar::Archive`] over one
/// decompressor): a tar entry's body can only be read in order, and this does
/// not split the gzip/xz stream. What is pipelined is the per-member downstream
/// work: a file body is read into a bounded buffer and handed to a preparation
/// worker, and one ordered writer commits prepared members to the payload in
/// archive order. Look-ahead is bounded by bytes ([`TAR_LOOKAHEAD_BYTES`]); a
/// member larger than the bound is streamed by the writer at its turn instead
/// of buffered, so memory stays at one read chunk. Preparation workers are
/// scoped threads that borrow the decoder's queue, the message sender, the
/// stop flag, and the pool rather than `spawn_cpu` tasks: a CPU closure would
/// need all of that state owned, and a worker submitted to the same CPU pool
/// could starve behind the pack jobs that wait for it. The payload sink stays
/// with the single ordered writer, the only thread that writes it. They share
/// the process-wide [`ArchiveWorkerSlots`] gate with ZIP decoders, so
/// overlapping archive sources cannot multiply into sources x cores
/// preparation threads.
///
/// Fires the progress callback after every kept entry using `consumed`
/// (compressed bytes consumed so far from [`CountingReader`]) as the progress
/// metric; [`CountingReader`] itself fires sub-entry callbacks at
/// [`SUB_ENTRY_CHUNK`] boundaries.
///
/// Every member is planned through [`StripPlanner`], whatever the strip value,
/// so a `..` or absolute member is rejected before it can become a payload
/// entry, paths are normalized, and two members that normalize to one path are
/// rejected. Only plain files are written: a directory is implied by its
/// children, and a link or special entry is counted and skipped instead, since
/// [`tar::Entry`] does not validate a link target. That skip applies at every
/// strip value, including 0: resolving an in-archive link target needs random
/// access the one-pass stream does not have, and following a link is the
/// unsafe choice. The returned count is the number of skipped entries; the caller
/// reports it as a non-critical warning.
#[expect(
    clippy::too_many_arguments,
    reason = "the tar pipeline threads decoder state, sink, progress, the cancellation token, and the worker bound through one call; a context struct would obscure which values the decoder advances"
)]
fn pack_tar_entries<R: Read>(
    archive: tar::Archive<R>,
    sink: &mut PayloadSink<'_>,
    consumed: &AtomicU64,
    total_compressed: u64,
    strip_components: u8,
    tool_id: &str,
    local_cb: Option<&dyn Fn(u64)>,
    pool: &PackControl,
) -> Result<usize, crate::error::ConductorError> {
    pack_tar_entries_with_limits(
        archive,
        sink,
        consumed,
        total_compressed,
        strip_components,
        tool_id,
        local_cb,
        pool,
        pool.cpu_parallelism().max(1),
        TAR_LOOKAHEAD_BYTES,
        None,
    )
}

/// [`pack_tar_entries`] with an explicit worker count, look-ahead, and hook.
///
/// The seam exists so a test can bound the run deterministically; production
/// always passes the pool's CPU parallelism, the default look-ahead, and no
/// hook.
#[expect(
    clippy::too_many_arguments,
    reason = "the tar pipeline passes archive, sink, progress, pool, worker bound, look-ahead, and a test hook explicitly; grouping them would hide the production/test seam"
)]
#[expect(
    clippy::too_many_lines,
    reason = "one loop interleaves decoding, admission, and ordered writes; splitting it would duplicate the stop and drain state"
)]
fn pack_tar_entries_with_limits<R: Read>(
    mut archive: tar::Archive<R>,
    sink: &mut PayloadSink<'_>,
    consumed: &AtomicU64,
    total_compressed: u64,
    strip_components: u8,
    tool_id: &str,
    local_cb: Option<&dyn Fn(u64)>,
    pool: &PackControl,
    workers: usize,
    budget_bytes: u64,
    prepare_hook: TarPrepareHook<'_>,
) -> Result<usize, crate::error::ConductorError> {
    use crate::error::ConductorError;

    let capacity = budget_bytes.max(1);
    let worker_count = workers.max(1);
    // The queue, the stop flag, and the message channel outlive the thread
    // scope so the spawned workers may borrow them; the scope joins every
    // worker before this function returns.
    let stop = AtomicBool::new(false);
    let queue = TarWorkQueue::new();
    let (sender, receiver) = std::sync::mpsc::channel::<TarWorkMessage>();
    std::thread::scope(|scope| -> Result<usize, ConductorError> {
        let _close_on_exit = TarQueueClose(&queue);
        let mut sender = Some(sender);
        let mut spawned = 0usize;
        let mut writer = TarWriter {
            receiver: &receiver,
            queue: &queue,
            pending: BTreeMap::new(),
            next_write: 0,
            in_flight: 0,
            capacity,
            stop: &stop,
            lowest_error: None,
            tool_id,
        };
        let mut planner = StripPlanner::new(strip_components, tool_id);
        let mut skipped_entries = 0usize;
        let mut buffer = vec![0u8; read_chunk_len()];
        let mut position = 0usize;

        for result in archive
            .entries()
            .map_err(|e| ConductorError::io("read tar entries", std::path::PathBuf::new(), e))?
        {
            // Member checkpoint: the decoder stops between members, and a
            // member body and its prepared write are checked at their own
            // chunk and queue checkpoints.
            if pool.is_cancelled() {
                return Err(ConductorError::Workflow(format!(
                    "tool {tool_id}: archive processing was cancelled"
                )));
            }
            let mut entry = result
                .map_err(|e| ConductorError::io("read tar entry", std::path::PathBuf::new(), e))?;
            let entry_type = entry.header().entry_type();
            if entry_type.is_pax_global_extensions()
                || entry_type.is_pax_local_extensions()
                || entry_type.is_gnu_longname()
                || entry_type.is_gnu_longlink()
            {
                continue;
            }
            if !entry_type.is_file() && !entry_type.is_dir() {
                skipped_entries += 1;
                continue;
            }
            let member_path = entry
                .path()
                .map_err(|e| {
                    ConductorError::io("read tar entry path", std::path::PathBuf::new(), e)
                })?
                .into_owned();
            let Some(stripped) = planner.plan(&member_path, entry_type.is_dir())? else {
                continue;
            };
            if entry_type.is_file() {
                let declared = entry.size();
                if declared > capacity {
                    // Larger than the look-ahead: the writer streams it at its
                    // turn, so a huge declared size never becomes a huge buffer.
                    writer.drain_until(sink, position, pool)?;
                    sink.start_file(&stripped)?;
                    loop {
                        if pool.is_cancelled() {
                            return Err(ConductorError::Workflow(format!(
                                "tool {tool_id}: archive processing was cancelled"
                            )));
                        }
                        let len = entry
                            .read(&mut buffer)
                            .map_err(|e| ConductorError::io("read tar entry", &stripped, e))?;
                        if len == 0 {
                            break;
                        }
                        sink.write_chunk(&buffer[..len])?;
                    }
                    writer.next_write += 1;
                } else {
                    writer.reserve(sink, declared.max(1), pool)?;
                    if spawned == 0 {
                        let sender = sender.take().expect("workers spawn once");
                        for _ in 0..worker_count {
                            let sender = sender.clone();
                            let queue = &queue;
                            let stop = &stop;
                            scope.spawn(move || {
                                tar_prepare_worker(
                                    queue,
                                    &sender,
                                    stop,
                                    pool,
                                    tool_id,
                                    prepare_hook,
                                );
                            });
                        }
                        spawned = worker_count;
                        // Every worker holds its own clone; the original went
                        // with the binding above, so the receiver disconnects
                        // once they all finish.
                    }
                    let bytes = read_tar_member(
                        &mut entry,
                        declared,
                        &stripped,
                        &mut buffer,
                        pool,
                        tool_id,
                    )?;
                    queue.push(TarWorkItem {
                        position,
                        path: stripped,
                        bytes,
                        reserved: declared.max(1),
                    });
                }
                position += 1;
            }
            let current = consumed.load(Ordering::Acquire).min(total_compressed);
            if let Some(cb) = local_cb.as_ref() {
                cb(current);
            }
        }
        queue.close();
        writer.finish(sink, position, pool)?;
        Ok(skipped_entries)
    })
}

/// Splits `path` into normal components, dropping `.` entries.
///
/// Rejects `..`, root and prefix components: an archive member must stay
/// inside the extraction directory.
fn normal_components(
    path: &std::path::Path,
) -> Result<Vec<std::ffi::OsString>, crate::error::ConductorError> {
    use crate::error::ConductorError;
    use std::path::Component;

    let mut components = Vec::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => components.push(part.to_os_string()),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(ConductorError::Workflow(format!(
                    "archive member '{}' escapes the extraction directory",
                    path.display()
                )));
            }
        }
    }
    Ok(components)
}

/// Plans the destination of every archive member after dropping
/// `strip_components` leading path components.
///
/// Returns one entry per member: `Some(path)` to extract, `None` for the
/// archive's root directory entry. The guards live in [`StripPlanner`] and
/// fail loudly, naming the tool, rather than silently skipping a member or
/// overwriting one.
///
/// There is no separate before/after member count: every member either plans
/// a path, is the skipped root directory, or errors, so a count comparison
/// would only restate the loop. The multi-root guard is the independent check,
/// because it fires on the archive's shape rather than on the loop's own
/// bookkeeping.
fn plan_stripped_paths(
    members: &[(std::path::PathBuf, bool)],
    strip_components: u8,
    tool_id: &str,
) -> Result<Vec<Option<std::path::PathBuf>>, crate::error::ConductorError> {
    let mut planner = StripPlanner::new(strip_components, tool_id);
    members.iter().map(|(path, is_directory)| planner.plan(path, *is_directory)).collect()
}

/// Read buffer for streaming a member body into the payload.
fn read_chunk_len() -> usize {
    usize::try_from(SUB_ENTRY_CHUNK).expect("SUB_ENTRY_CHUNK fits usize")
}

/// The single-pass payload written from an archive's member stream.
#[derive(Debug)]
struct PackedArchive {
    /// Temp root holding the payload file. Dropping it removes the file, so a
    /// payload is cleaned up on success and on every error path alike.
    temp_root: mediapm_utils::temp::ManagedTempDir,
    /// Sum of file-member bytes written, the compress budget's final total.
    content_bytes: u64,
    /// Executable path picked from member names, if one matched the tool id.
    exec_candidate: Option<String>,
    /// Link or special entries skipped while packing.
    skipped_entries: usize,
}

/// Name of the payload file inside a [`PackedArchive`]'s temp root.
const PAYLOAD_FILE_NAME: &str = "payload.zip";

impl PackedArchive {
    /// The seekable file holding the uncompressed ZIP payload: one stored
    /// entry per regular file member.
    fn payload_path(&self) -> std::path::PathBuf {
        self.temp_root.path().join(PAYLOAD_FILE_NAME)
    }
}

/// The payload's own facts, independent of where its file lives.
#[derive(Debug)]
struct PayloadMeta {
    content_bytes: u64,
    exec_candidate: Option<String>,
    skipped_entries: usize,
}

/// Writes archive members into the uncompressed ZIP payload as they stream.
///
/// This replaces a repack of an extracted directory tree: one pass reads each
/// member and writes it once, and the executable path comes from member names
/// instead of a filesystem walk.
///
/// Entry order follows the archive's member order, not a sorted tree walk, so
/// the payload's bytes and hash are not stable across archive formats; its
/// contents (file set and per-file bytes) are the contract.
struct PayloadSink<'a> {
    writer: zip::ZipWriter<std::fs::File>,
    options: zip::write::SimpleFileOptions,
    compress_cb: Option<&'a dyn Fn(u64)>,
    content_bytes: u64,
    tool_id: &'a str,
    exec_direct: Option<String>,
    exec_exe: Option<String>,
}

impl<'a> PayloadSink<'a> {
    fn new(tool_id: &'a str, compress_cb: Option<&'a dyn Fn(u64)>, file: std::fs::File) -> Self {
        Self {
            writer: zip::ZipWriter::new(file),
            options: zip::write::SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Stored),
            compress_cb,
            content_bytes: 0,
            tool_id,
            exec_direct: None,
            exec_exe: None,
        }
    }

    /// Starts one file member at its payload-relative path and records it as
    /// an executable candidate when its name matches the tool id.
    fn start_file(&mut self, path: &std::path::Path) -> Result<(), crate::error::ConductorError> {
        let wire = wire_path(path);
        self.start_file_with_wire(path, wire)
    }

    /// [`PayloadSink::start_file`] with the wire path already rendered.
    ///
    /// The tar pipeline renders it on a preparation worker, so the ordered
    /// writer only commits the prepared entry.
    fn start_file_with_wire(
        &mut self,
        path: &std::path::Path,
        wire: String,
    ) -> Result<(), crate::error::ConductorError> {
        use crate::error::ConductorError;

        self.writer.start_file(wire.clone(), self.options).map_err(|e| {
            ConductorError::Workflow(format!("failed to start zip entry '{wire}': {e}"))
        })?;
        let name = path.file_name().and_then(std::ffi::OsStr::to_str);
        let exe_name = format!("{}.exe", self.tool_id);
        if name == Some(self.tool_id) {
            self.exec_direct.get_or_insert(wire);
        } else if name == Some(exe_name.as_str()) {
            self.exec_exe.get_or_insert(wire);
        }
        Ok(())
    }

    /// Appends one chunk to the current entry and reports content progress.
    fn write_chunk(&mut self, chunk: &[u8]) -> Result<(), crate::error::ConductorError> {
        use crate::error::ConductorError;
        use std::io::Write;

        self.writer
            .write_all(chunk)
            .map_err(|e| ConductorError::Workflow(format!("failed to write zip entry: {e}")))?;
        self.content_bytes += chunk.len() as u64;
        if let Some(cb) = self.compress_cb {
            cb(self.content_bytes);
        }
        Ok(())
    }

    /// Finalizes the payload, dropping the write handle so the file can be
    /// reopened for streaming. Returns the content total and the preferred
    /// executable candidate (`{tool_id}` before `{tool_id}.exe`).
    fn finish(self) -> Result<(u64, Option<String>), crate::error::ConductorError> {
        use crate::error::ConductorError;

        let Self { writer, content_bytes, exec_direct, exec_exe, .. } = self;
        writer.finish().map_err(|e| {
            ConductorError::Workflow(format!("failed to finalize zip archive: {e}"))
        })?;
        Ok((content_bytes, exec_direct.or(exec_exe)))
    }
}

/// The scheduling facts archive packing needs from a [`TaskPool`].
///
/// Owned rather than borrowed so a pack can run on the CPU pool itself: the
/// closure handed to [`TaskPool::spawn_cpu`] must be `'static`, and a
/// `&TaskPool` cannot cross. The cancellation flag is shared with the pool, so
/// a cancelled run still stops the pack at its member and chunk checkpoints.
#[derive(Clone)]
struct PackControl {
    /// Shared with the owning pool; see [`TaskPool::cancellation_flag`].
    cancelled: Arc<AtomicBool>,
    /// How many archive workers may run at once.
    parallelism: usize,
    /// Test-only hook run when a pack starts; production never installs one.
    #[cfg(test)]
    entry_hook: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl PackControl {
    /// Captures a pool's cancellation flag and CPU width.
    fn from_pool(pool: &TaskPool) -> Self {
        Self {
            cancelled: pool.cancellation_flag(),
            parallelism: pool.cpu_parallelism(),
            #[cfg(test)]
            entry_hook: pack_entry_hook(),
        }
    }

    /// Returns whether the owning pool was cancelled.
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Returns how many archive workers may run at once.
    fn cpu_parallelism(&self) -> usize {
        self.parallelism
    }

    /// A control for unit tests: an uncancelled flag and the host's width.
    ///
    /// Built directly rather than from a temporary [`TaskPool`], whose drop
    /// would cancel the shared flag.
    #[cfg(test)]
    fn isolated() -> Self {
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
            parallelism: std::thread::available_parallelism()
                .map_or(1, std::num::NonZeroUsize::get),
            entry_hook: pack_entry_hook(),
        }
    }

    /// Runs the test-only pack-entry hook, if one is installed.
    #[cfg(test)]
    fn observe_entry(&self) {
        if let Some(hook) = &self.entry_hook {
            hook();
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Hook installed by a test on this thread and cloned into every
    /// [`PackControl`] created from it afterwards: a witness that several
    /// sources pack at once. Production never sets it.
    static PACK_ENTRY_HOOK: std::cell::RefCell<Option<Arc<dyn Fn() + Send + Sync>>> =
        const { std::cell::RefCell::new(None) };
}

/// Returns the pack-entry hook installed on this thread, if any.
#[cfg(test)]
fn pack_entry_hook() -> Option<Arc<dyn Fn() + Send + Sync>> {
    PACK_ENTRY_HOOK.with(|hook| hook.borrow().clone())
}

/// Packs archive bytes into an uncompressed ZIP payload in one pass.
///
/// `format` must be `Some(ARCHIVE_ZIP)`, `Some(ARCHIVE_TAR_GZ)`, or
/// `Some(ARCHIVE_TAR_XZ)`. Binary payloads are not packed through this
/// function — they bypass to direct CAS import.
///
/// The payload is written to a seekable file in a [`ManagedTempDir`]
/// (`mediapm_utils::temp`), never to a `Vec`: the caller streams the file into
/// CAS, so a large tool archive is not held in memory twice. The temp root is
/// owned by the returned [`PackedArchive`] and removed when it drops.
///
/// When `local_cb` is `Some`, fires per-entry decompress progress callbacks;
/// when `compress_cb` is `Some`, fires per-chunk callbacks as member bytes are
/// written to the payload.
///
/// [`ManagedTempDir`]: mediapm_utils::temp::ManagedTempDir
#[cfg(feature = "tool-presets")]
fn pack_archive(
    bytes: &[u8],
    format: Option<&str>,
    layout: ArchiveLayout,
    tool_id: &str,
    local_cb: Option<&dyn Fn(u64)>,
    compress_cb: Option<&dyn Fn(u64)>,
    pool: &PackControl,
) -> Result<PackedArchive, crate::error::ConductorError> {
    use crate::error::ConductorError;

    let temp_root = mediapm_utils::temp::output_dir().map_err(|source| {
        ConductorError::io("create payload temp dir", std::env::temp_dir(), source)
    })?;
    let meta = pack_archive_into(
        bytes,
        format,
        layout,
        tool_id,
        local_cb,
        compress_cb,
        temp_root.path(),
        pool,
    )?;
    Ok(PackedArchive {
        temp_root,
        content_bytes: meta.content_bytes,
        exec_candidate: meta.exec_candidate,
        skipped_entries: meta.skipped_entries,
    })
}

/// Writes the payload file into `temp_root`, which the caller owns.
///
/// Split from [`pack_archive`] so a caller can supply the temp root and prove
/// its cleanup; production always goes through [`pack_archive`].
#[expect(
    clippy::too_many_arguments,
    reason = "the payload pipeline passes format, layout, callbacks, temp root, and pool explicitly; grouping them would hide the production/test seam"
)]
fn pack_archive_into(
    bytes: &[u8],
    format: Option<&str>,
    layout: ArchiveLayout,
    tool_id: &str,
    local_cb: Option<&dyn Fn(u64)>,
    compress_cb: Option<&dyn Fn(u64)>,
    temp_root: &std::path::Path,
    pool: &PackControl,
) -> Result<PayloadMeta, crate::error::ConductorError> {
    use crate::error::ConductorError;

    #[cfg(test)]
    pool.observe_entry();
    let payload_path = temp_root.join(PAYLOAD_FILE_NAME);
    let file = std::fs::File::create(&payload_path)
        .map_err(|source| ConductorError::io("create payload file", &payload_path, source))?;
    let mut sink = PayloadSink::new(tool_id, compress_cb, file);
    // The archive pipeline reports format failures without a path; name the
    // temp tree so a failed pack is attributable and a leftover root is
    // findable. I/O errors already carry their own path.
    let name_temp_root = |error: ConductorError| match error {
        ConductorError::Workflow(message) => ConductorError::Workflow(format!(
            "{message} (payload temp dir: {})",
            temp_root.display()
        )),
        other => other,
    };
    let packed = match format {
        Some(ARCHIVE_ZIP) => {
            pack_zip_entries(bytes, &mut sink, layout.strip_components, tool_id, local_cb, pool)
        }
        Some(ARCHIVE_TAR_GZ) => {
            pack_tar_gz(bytes, &mut sink, layout.strip_components, tool_id, local_cb, pool)
        }
        Some(ARCHIVE_TAR_XZ) => {
            pack_tar_xz(bytes, &mut sink, layout.strip_components, tool_id, local_cb, pool)
        }
        Some(other) => {
            Err(ConductorError::Workflow(format!("unsupported archive format: {other}")))
        }
        None => Err(ConductorError::Workflow(
            "pack_archive called with None format (binary payload)".to_string(),
        )),
    };
    let skipped_entries = packed.map_err(&name_temp_root)?;
    let (content_bytes, exec_candidate) = sink.finish().map_err(&name_temp_root)?;
    Ok(PayloadMeta { content_bytes, exec_candidate, skipped_entries })
}

/// Wraps an async reader and hashes every byte it yields.
///
/// The CAS stream is then the only reader of the payload's digest: the SHA-256
/// recorded in the payload README is the digest of exactly the bytes stored,
/// not of an earlier buffer that could drift from them.
struct Sha256Tee<R> {
    inner: R,
    hasher: sha2::Sha256,
}

impl<R> Sha256Tee<R> {
    fn new(inner: R) -> Self {
        use sha2::Digest;
        Self { inner, hasher: sha2::Sha256::new() }
    }

    /// Lowercase hex of everything read through the tee so far.
    fn finish_hex(self) -> String {
        use sha2::Digest;
        format!("{:x}", self.hasher.finalize())
    }
}

impl<R: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for Sha256Tee<R> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use sha2::Digest;

        let this = self.get_mut();
        let before = buf.filled().len();
        let result = std::pin::Pin::new(&mut this.inner).poll_read(cx, buf);
        if let std::task::Poll::Ready(Ok(())) = &result {
            this.hasher.update(&buf.filled()[before..]);
        }
        result
    }
}

/// Whether a ZIP member is neither a plain file nor a directory.
///
/// `unix_mode` carries the file-type bits only when the archive records a
/// Unix mode; a mode with no type bits (or no mode at all) is a plain file,
/// which is what a DOS-written entry means. Only [`pack_zip_entries`] under a
/// nonzero strip consults this: a link's target is never resolved, so a
/// stripped payload cannot contain one.
#[cfg(feature = "tool-presets")]
fn zip_member_is_special(unix_mode: Option<u32>) -> bool {
    const S_IFMT: u32 = 0o170_000;
    const S_IFREG: u32 = 0o100_000;
    const S_IFDIR: u32 = 0o040_000;
    match unix_mode.map(|mode| mode & S_IFMT) {
        None | Some(0 | S_IFREG | S_IFDIR) => false,
        Some(_) => true,
    }
}

/// One ZIP member kept for packing: its archive index (for a second
/// `by_index` read), its enclosed path, whether it is a directory, and the
/// central-directory sizes the parallel decode admits and reports.
#[cfg(feature = "tool-presets")]
struct ZipMember {
    index: usize,
    path: std::path::PathBuf,
    is_directory: bool,
    compressed_size: u64,
    uncompressed_size: u64,
}

/// Upper bound on decoded ZIP member bytes buffered ahead of the ordered
/// writer.
///
/// This is a hard cap, not an estimate. A member whose declared size fits is
/// reserved against it before it is read, so the look-ahead is bounded by
/// bytes rather than by a count of members. A member that does not fit is
/// streamed by the ordered writer instead of buffered, so an archive declaring
/// a huge member cannot make a decoder allocate past the cap. Every archive in
/// the process also shares one gate of this size, so the bound holds across
/// concurrent sources as well as within one.
#[cfg(feature = "tool-presets")]
const ZIP_LOOKAHEAD_BYTES: u64 = 256 * 1024 * 1024;

/// One ZIP file member to decode, in archive member order.
#[cfg(feature = "tool-presets")]
struct ZipWorkItem {
    /// Archive index for `by_index`.
    index: usize,
    /// Payload-relative destination.
    out_path: std::path::PathBuf,
    /// Compressed size, the progress weight.
    compressed_size: u64,
    /// Declared uncompressed size: the admission weight and the read cap.
    uncompressed_size: u64,
}

/// A held byte reservation that returns its bytes when dropped.
///
/// The writer owns it once a member is decoded, so a stopped run, a dropped
/// pending member, and a panic all return the bytes instead of leaking them.
#[cfg(feature = "tool-presets")]
struct ZipReservation<'a> {
    budget: &'a ZipByteBudget,
    bytes: u64,
}

#[cfg(feature = "tool-presets")]
impl Drop for ZipReservation<'_> {
    fn drop(&mut self) {
        self.budget.release(self.bytes);
    }
}

/// One decoded member delivered to the ordered writer.
#[cfg(feature = "tool-presets")]
struct DecodedZipMember<'a> {
    out_path: std::path::PathBuf,
    bytes: Vec<u8>,
    compressed_size: u64,
    /// Held until the writer writes or drops the member.
    _reservation: ZipReservation<'a>,
}

/// What a decode worker sends the ordered writer.
#[cfg(feature = "tool-presets")]
enum ZipDecodeMessage<'a> {
    /// A member decoded whole, ready to be written at its position.
    Member { position: usize, member: DecodedZipMember<'a> },
    /// A member too large to buffer; the writer streams it at its position.
    Sequential { position: usize, index: usize, out_path: std::path::PathBuf, compressed_size: u64 },
    /// A member failed; the writer keeps the lowest position.
    Failed { position: usize, error: crate::error::ConductorError },
    /// A worker could not open its archive view; not tied to one member.
    Fatal { error: crate::error::ConductorError },
}

/// Byte-bounded, position-ordered admission for the parallel ZIP decoders.
///
/// Reservations are granted in member order: a later member never holds budget
/// that an earlier one is waiting for, which is what keeps the ordered writer
/// from deadlocking against out-of-order buffers.
#[cfg(feature = "tool-presets")]
struct ZipByteBudget {
    capacity: u64,
    state: Mutex<ZipBudgetState>,
    changed: std::sync::Condvar,
}

/// The mutable half of [`ZipByteBudget`].
#[cfg(feature = "tool-presets")]
struct ZipBudgetState {
    available: u64,
    /// Next member position allowed to reserve.
    turn: usize,
    /// Set when the run stopped; every waiter wakes and gives up.
    stopped: bool,
}

#[cfg(feature = "tool-presets")]
impl ZipByteBudget {
    fn new(capacity: u64) -> Self {
        Self {
            capacity,
            state: Mutex::new(ZipBudgetState { available: capacity, turn: 0, stopped: false }),
            changed: std::sync::Condvar::new(),
        }
    }

    /// Whether a member of `size` bytes fits in this archive's look-ahead.
    ///
    /// A member that does not fit is streamed by the writer, never buffered.
    fn admits(&self, size: u64) -> bool {
        size <= self.capacity
    }

    /// Reserves `want` bytes (capped to the budget) for `position`.
    ///
    /// Waits until `position` is the next member in order and the bytes fit,
    /// re-checking cancellation while it waits. Returns `None` when the run
    /// stopped first. The process-wide gate is taken after the turn is seen and
    /// without holding this archive's lock: a later position of the same
    /// archive cannot overtake this one, while a release never waits for the
    /// lock a global waiter might hold.
    fn acquire(
        &self,
        position: usize,
        want: u64,
        stop_after: &AtomicUsize,
        pool: &PackControl,
    ) -> Option<ZipReservation<'_>> {
        let want = want.clamp(1, self.capacity);
        {
            let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            loop {
                if state.stopped
                    || position >= stop_after.load(Ordering::Acquire)
                    || pool.is_cancelled()
                {
                    return None;
                }
                if position == state.turn && state.available >= want {
                    break;
                }
                state = self.changed.wait(state).unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        }
        let stopped = || {
            self.is_stopped()
                || position >= stop_after.load(Ordering::Acquire)
                || pool.is_cancelled()
        };
        zip_global_budget().acquire(want, stopped)?;
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.stopped || position >= stop_after.load(Ordering::Acquire) || pool.is_cancelled() {
            drop(state);
            zip_global_budget().release(want);
            return None;
        }
        // No other thread can advance `turn` past `position`, and releases only
        // add to `available`, so the reservation still fits.
        state.available -= want;
        state.turn += 1;
        self.changed.notify_all();
        Some(ZipReservation { budget: self, bytes: want })
    }

    /// Advances past `position` without reserving, for a member the writer
    /// streams instead of buffering.
    fn pass(&self, position: usize, stop_after: &AtomicUsize, pool: &PackControl) -> bool {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if state.stopped
                || position >= stop_after.load(Ordering::Acquire)
                || pool.is_cancelled()
            {
                return false;
            }
            if position == state.turn {
                state.turn += 1;
                self.changed.notify_all();
                return true;
            }
            state = self.changed.wait(state).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Returns reserved bytes to the budget.
    ///
    /// The process-wide bytes go first: a thread may be waiting on them while
    /// holding this archive's lock, so this path must not need that lock first.
    fn release(&self, bytes: u64) {
        zip_global_budget().release(bytes);
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.available += bytes;
        self.changed.notify_all();
    }

    /// Whether the run has stopped.
    fn is_stopped(&self) -> bool {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).stopped
    }

    /// Wakes every waiter so they observe the stop.
    fn stop(&self) {
        {
            let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            state.stopped = true;
            self.changed.notify_all();
        }
        // A decoder may be waiting on the process-wide gate for bytes that
        // queued members hold; only the stop can release it. The archive lock
        // is already released, so this cannot deadlock against a waiter that
        // holds the global lock while it reads the stop flag.
        zip_global_budget().wake_all();
    }
}

/// Process-wide byte admission shared by every parallel ZIP pack.
///
/// The per-archive budget bounds one archive; this gate bounds them together,
/// so concurrent sources cannot each reserve the full look-ahead.
#[cfg(feature = "tool-presets")]
struct ZipGlobalBudget {
    capacity: u64,
    available: Mutex<u64>,
    changed: std::sync::Condvar,
}

#[cfg(feature = "tool-presets")]
static ZIP_GLOBAL_BUDGET: std::sync::OnceLock<ZipGlobalBudget> = std::sync::OnceLock::new();

#[cfg(feature = "tool-presets")]
fn zip_global_budget() -> &'static ZipGlobalBudget {
    ZIP_GLOBAL_BUDGET.get_or_init(|| ZipGlobalBudget {
        capacity: ZIP_LOOKAHEAD_BYTES,
        available: Mutex::new(ZIP_LOOKAHEAD_BYTES),
        changed: std::sync::Condvar::new(),
    })
}

#[cfg(feature = "tool-presets")]
impl ZipGlobalBudget {
    /// Waits until `want` bytes are free, then takes them.
    ///
    /// `stopped` is re-checked before every wait and after every wake, so a
    /// decoder blocked here gives up once its run stops instead of waiting for
    /// bytes that queued members may hold until the receiver drops.
    fn acquire(&self, want: u64, stopped: impl Fn() -> bool) -> Option<()> {
        let want = want.min(self.capacity);
        let mut available =
            self.available.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if stopped() {
                return None;
            }
            if *available >= want {
                *available -= want;
                return Some(());
            }
            available =
                self.changed.wait(available).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Wakes every waiter so it re-checks its stop condition.
    ///
    /// Takes the lock so a waiter that checked its condition and has not waited
    /// yet cannot miss the notification.
    fn wake_all(&self) {
        let _available = self.available.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        self.changed.notify_all();
    }

    /// Returns bytes to the process-wide gate.
    fn release(&self, bytes: u64) {
        let mut available =
            self.available.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        *available = (*available + bytes).min(self.capacity);
        self.changed.notify_all();
    }
}

/// Process-wide cap on archive workers actually decoding or preparing at once.
///
/// Worker threads still exist per archive, but only a host-sized number work
/// at a time, so concurrent sources cannot multiply the working set: a ZIP
/// archive runs one decoder thread per worker, and a tar archive runs one
/// preparation worker per worker, so several overlapping archives would
/// otherwise reach sources x cores threads. A thread waits for a slot only
/// after its byte reservation or queue turn is granted and holds the slot only
/// while working, so slot holders always progress. ZIP and tar share the gate
/// because they are the same kind of work on the same host.
#[cfg(feature = "tool-presets")]
struct ArchiveWorkerSlots {
    /// Kept for tests to state the expected overlap; production only counts.
    #[cfg(test)]
    capacity: usize,
    available: Mutex<usize>,
    changed: std::sync::Condvar,
}

#[cfg(feature = "tool-presets")]
static ARCHIVE_WORKER_SLOTS: std::sync::OnceLock<ArchiveWorkerSlots> = std::sync::OnceLock::new();

#[cfg(feature = "tool-presets")]
fn archive_worker_slots() -> &'static ArchiveWorkerSlots {
    ARCHIVE_WORKER_SLOTS.get_or_init(|| {
        let capacity = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
        ArchiveWorkerSlots {
            #[cfg(test)]
            capacity,
            available: Mutex::new(capacity),
            changed: std::sync::Condvar::new(),
        }
    })
}

/// One held decoder slot, returned on drop.
#[cfg(feature = "tool-presets")]
struct ArchiveWorkerSlot;

#[cfg(feature = "tool-presets")]
impl ArchiveWorkerSlots {
    #[cfg(test)]
    fn capacity(&self) -> usize {
        self.capacity
    }

    fn acquire(&self) -> ArchiveWorkerSlot {
        let mut available =
            self.available.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        while *available == 0 {
            available =
                self.changed.wait(available).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        *available -= 1;
        ArchiveWorkerSlot
    }

    fn release(&self) {
        let mut available =
            self.available.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        *available += 1;
        self.changed.notify_one();
    }
}

#[cfg(feature = "tool-presets")]
impl Drop for ArchiveWorkerSlot {
    fn drop(&mut self) {
        archive_worker_slots().release();
    }
}

/// Test hook fired when a worker starts decoding one member.
///
/// Production passes `None`; the parallel-witness test installs a barrier so
/// two decodes must overlap before either can finish, and the failure tests
/// inject a decode outcome per member position.
#[cfg(feature = "tool-presets")]
type ZipDecodeHook<'a> = Option<&'a (dyn Fn(usize) + Sync)>;

/// Packs a ZIP archive by decoding its file members in parallel.
///
/// Validation and path planning stay sequential and happen first, so a bad
/// member rejects the whole archive before any payload byte is written. The
/// pack itself runs on the CPU pool ([`TaskPool::spawn_cpu`]), so several
/// source archives pack at once; the decoders then run on scoped threads
/// rather than through `spawn_cpu`: they borrow the source bytes directly (a
/// CPU closure would need an owned copy per member), and a decoder submitted to
/// the same CPU pool could starve behind the pack jobs that wait for it. The
/// process-wide [`ArchiveWorkerSlots`] gate bounds how many decode at once, and
/// the shared cancellation flag is checked per member and per chunk. One
/// ordered writer on the enclosing thread consumes the decoded members in
/// archive order, which is what keeps the payload deterministic and the
/// first-executable selection stable.
#[cfg(feature = "tool-presets")]
fn pack_zip_entries(
    bytes: &[u8],
    sink: &mut PayloadSink<'_>,
    strip_components: u8,
    tool_id: &str,
    local_cb: Option<&dyn Fn(u64)>,
    pool: &PackControl,
) -> Result<usize, crate::error::ConductorError> {
    let workers = pool.cpu_parallelism().max(1);
    pack_zip_entries_with_workers(
        bytes,
        sink,
        strip_components,
        tool_id,
        local_cb,
        pool,
        workers,
        None,
    )
}

/// [`pack_zip_entries`] with an explicit decoder count and test hook.
///
/// The seam exists so a test can bound the run deterministically; production
/// always passes the pool's CPU parallelism and no hook.
#[cfg(feature = "tool-presets")]
#[expect(
    clippy::too_many_arguments,
    reason = "the ZIP pipeline passes source bytes, sink, layout, progress, pool, worker bound, and a test hook explicitly; grouping them would hide the production/test seam"
)]
fn pack_zip_entries_with_workers(
    bytes: &[u8],
    sink: &mut PayloadSink<'_>,
    strip_components: u8,
    tool_id: &str,
    local_cb: Option<&dyn Fn(u64)>,
    pool: &PackControl,
    workers: usize,
    decode_hook: ZipDecodeHook<'_>,
) -> Result<usize, crate::error::ConductorError> {
    pack_zip_entries_with_limits(
        bytes,
        sink,
        strip_components,
        tool_id,
        local_cb,
        pool,
        workers,
        ZIP_LOOKAHEAD_BYTES,
        decode_hook,
    )
}

/// [`pack_zip_entries_with_workers`] with an explicit per-archive byte budget.
///
/// The budget is a parameter so a test can drive the oversized-member path with
/// a small archive instead of allocating a real member past 256 MiB.
#[cfg(feature = "tool-presets")]
#[expect(
    clippy::too_many_arguments,
    reason = "the ZIP pipeline passes source bytes, sink, layout, progress, pool, worker bound, byte budget, and a test hook explicitly; grouping them would hide the production/test seam"
)]
fn pack_zip_entries_with_limits(
    bytes: &[u8],
    sink: &mut PayloadSink<'_>,
    strip_components: u8,
    tool_id: &str,
    local_cb: Option<&dyn Fn(u64)>,
    pool: &PackControl,
    workers: usize,
    budget_bytes: u64,
    decode_hook: ZipDecodeHook<'_>,
) -> Result<usize, crate::error::ConductorError> {
    use crate::error::ConductorError;

    // Validate every member before writing any of them: a bad name in a later
    // entry rejects the whole fetch instead of leaving earlier entries in the
    // payload. A link or special entry is dropped here, before planning, so it
    // cannot count toward the single-root guard or a path collision. The
    // planning archive is dropped before the workers open their own views.
    let (members, skipped_entries) = {
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(bytes))
            .map_err(|e| ConductorError::Workflow(format!("ZIP open error: {e}")))?;
        let mut members = Vec::with_capacity(archive.len());
        let mut skipped_entries = 0usize;
        for i in 0..archive.len() {
            if pool.is_cancelled() {
                return Err(ConductorError::Workflow(format!(
                    "tool {tool_id}: archive processing was cancelled at member {i}"
                )));
            }
            let file = archive
                .by_index(i)
                .map_err(|e| ConductorError::Workflow(format!("ZIP entry error: {e}")))?;
            let name = file
                .name()
                .map_err(|e| ConductorError::Workflow(format!("ZIP entry name error: {e}")))?
                .to_string();
            let enclosed = file.enclosed_name().ok_or_else(|| {
                ConductorError::Workflow(format!(
                    "unsafe ZIP entry name '{name}' at index {i}, escaping destination"
                ))
            })?;
            if strip_components > 0 && zip_member_is_special(file.unix_mode()) {
                skipped_entries += 1;
                continue;
            }
            members.push(ZipMember {
                index: i,
                path: enclosed,
                is_directory: name.ends_with('/'),
                compressed_size: file.compressed_size(),
                uncompressed_size: file.size(),
            });
        }
        (members, skipped_entries)
    };
    let plan_input: Vec<(std::path::PathBuf, bool)> =
        members.iter().map(|member| (member.path.clone(), member.is_directory)).collect();
    let enclosed_paths = plan_stripped_paths(&plan_input, strip_components, tool_id)?;

    let items: Vec<ZipWorkItem> = members
        .iter()
        .zip(enclosed_paths)
        .filter_map(|(member, planned)| {
            let out_path = planned?;
            if member.is_directory {
                return None;
            }
            Some(ZipWorkItem {
                index: member.index,
                out_path,
                compressed_size: member.compressed_size,
                uncompressed_size: member.uncompressed_size,
            })
        })
        .collect();
    if items.is_empty() {
        return Ok(skipped_entries);
    }

    let workers = workers.clamp(1, items.len());
    let budget = ZipByteBudget::new(budget_bytes);
    // Lowest position still allowed to run: a member error stops every later
    // member, while earlier claimed members finish so a lower error is seen.
    let stop_after = AtomicUsize::new(usize::MAX);
    let next_claim = AtomicUsize::new(0);
    let (sender, receiver) = std::sync::mpsc::channel::<ZipDecodeMessage>();

    let _written = std::thread::scope(|scope| {
        for _ in 0..workers {
            let sender = sender.clone();
            let budget = &budget;
            let stop_after = &stop_after;
            let next_claim = &next_claim;
            let items = &items;
            scope.spawn(move || {
                decode_zip_workers(
                    bytes,
                    items,
                    next_claim,
                    stop_after,
                    budget,
                    pool,
                    tool_id,
                    decode_hook,
                    &sender,
                );
            });
        }
        drop(sender);
        write_zip_members(bytes, &receiver, sink, &budget, &stop_after, pool, tool_id, local_cb)
    })?;

    Ok(skipped_entries)
}

/// Runs one decoder worker until the members are claimed or the run stops.
///
/// Each worker owns an independent [`zip::ZipArchive`] view over the shared
/// source slice, so `by_index` seeks never contend.
#[cfg(feature = "tool-presets")]
#[expect(
    clippy::too_many_arguments,
    reason = "a worker threads the shared decode state through one call; a context struct would obscure which values it advances"
)]
fn decode_zip_workers<'a>(
    bytes: &[u8],
    items: &[ZipWorkItem],
    next_claim: &AtomicUsize,
    stop_after: &AtomicUsize,
    budget: &'a ZipByteBudget,
    pool: &PackControl,
    tool_id: &str,
    decode_hook: ZipDecodeHook<'_>,
    sender: &std::sync::mpsc::Sender<ZipDecodeMessage<'a>>,
) {
    use crate::error::ConductorError;

    let mut archive = match zip::ZipArchive::new(std::io::Cursor::new(bytes)) {
        Ok(archive) => archive,
        Err(error) => {
            let _ = sender.send(ZipDecodeMessage::Fatal {
                error: ConductorError::Workflow(format!("ZIP open error: {error}")),
            });
            return;
        }
    };
    // One read buffer per worker, reused across every member it decodes.
    let mut buffer = vec![0u8; read_chunk_len()];
    loop {
        let position = next_claim.fetch_add(1, Ordering::AcqRel);
        if position >= items.len() || position >= stop_after.load(Ordering::Acquire) {
            return;
        }
        let item = &items[position];
        if !budget.admits(item.uncompressed_size) {
            // Larger than the look-ahead: the writer streams it in order, so a
            // huge declared size never becomes a huge buffer here.
            if !budget.pass(position, stop_after, pool) {
                budget.stop();
                return;
            }
            let sequential = ZipDecodeMessage::Sequential {
                position,
                index: item.index,
                out_path: item.out_path.clone(),
                compressed_size: item.compressed_size,
            };
            if sender.send(sequential).is_err() {
                return;
            }
            continue;
        }
        let Some(reservation) = budget.acquire(position, item.uncompressed_size, stop_after, pool)
        else {
            budget.stop();
            return;
        };
        let slot = archive_worker_slots().acquire();
        // A panicking decoder or progress hook must not hang the scope: the
        // catch turns it into a member failure and stops the run.
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if let Some(hook) = decode_hook {
                hook(position);
            }
            decode_zip_member(&mut archive, item, &mut buffer, tool_id, pool, stop_after, position)
        }));
        drop(slot);
        match outcome {
            Ok(ZipMemberOutcome::Decoded(decoded)) => {
                let member = DecodedZipMember {
                    out_path: item.out_path.clone(),
                    bytes: decoded,
                    compressed_size: item.compressed_size,
                    _reservation: reservation,
                };
                if sender.send(ZipDecodeMessage::Member { position, member }).is_err() {
                    return;
                }
            }
            Ok(ZipMemberOutcome::Failed(error)) => {
                drop(reservation);
                let _ = sender.send(ZipDecodeMessage::Failed { position, error });
            }
            Ok(ZipMemberOutcome::Stopped) => {
                drop(reservation);
                budget.stop();
                return;
            }
            Err(_) => {
                // The reservation guard returns its bytes while unwinding.
                drop(reservation);
                budget.stop();
                stop_after.fetch_min(position, Ordering::AcqRel);
                let _ = sender.send(ZipDecodeMessage::Failed {
                    position,
                    error: ConductorError::Workflow(format!(
                        "tool {tool_id}: ZIP decoder panicked at member {position}"
                    )),
                });
                return;
            }
        }
    }
}

/// The outcome of decoding one ZIP member.
#[cfg(feature = "tool-presets")]
enum ZipMemberOutcome {
    /// The member decoded whole.
    Decoded(Vec<u8>),
    /// The member failed; the error names the member.
    Failed(crate::error::ConductorError),
    /// Cancellation or a stop was observed; nothing is reported.
    Stopped,
}

/// Reads one member into memory, capped by its declared size.
///
/// The cap is the reservation: a member is only buffered when it fits the
/// look-ahead, and one that expands beyond its central-directory size is an
/// error, not an unbounded `Vec`. `try_reserve` grows the buffer by the bytes
/// actually read instead of the doubling slack a plain `extend` allocates.
#[cfg(feature = "tool-presets")]
fn decode_zip_member(
    archive: &mut zip::ZipArchive<std::io::Cursor<&[u8]>>,
    item: &ZipWorkItem,
    buffer: &mut [u8],
    tool_id: &str,
    pool: &PackControl,
    stop_after: &AtomicUsize,
    position: usize,
) -> ZipMemberOutcome {
    use crate::error::ConductorError;

    let mut file = match archive.by_index(item.index) {
        Ok(file) => file,
        Err(error) => {
            return ZipMemberOutcome::Failed(ConductorError::Workflow(format!(
                "ZIP entry error: {error}"
            )));
        }
    };
    let mut decoded = Vec::new();
    loop {
        if pool.is_cancelled() || position >= stop_after.load(Ordering::Acquire) {
            return ZipMemberOutcome::Stopped;
        }
        let len = match file.read(buffer) {
            Ok(len) => len,
            Err(error) => {
                return ZipMemberOutcome::Failed(ConductorError::io(
                    "read zip entry",
                    &item.out_path,
                    error,
                ));
            }
        };
        if len == 0 {
            return ZipMemberOutcome::Decoded(decoded);
        }
        let grown = decoded.len() as u64 + len as u64;
        if grown > item.uncompressed_size {
            return ZipMemberOutcome::Failed(ConductorError::Workflow(format!(
                "tool {tool_id}: ZIP member {} '{}' expands past its declared size ({} bytes)",
                item.index,
                item.out_path.display(),
                item.uncompressed_size
            )));
        }
        if decoded.try_reserve(len).is_err() {
            return ZipMemberOutcome::Failed(ConductorError::Workflow(format!(
                "tool {tool_id}: ZIP member {} cannot be buffered ({grown} bytes)",
                item.index
            )));
        }
        decoded.extend_from_slice(&buffer[..len]);
    }
}

/// Interval between cancellation checks while the ordered writer waits for a
/// decoder.
const ZIP_WRITE_POLL: std::time::Duration = std::time::Duration::from_millis(20);

/// A member the writer has received but not written yet.
#[cfg(feature = "tool-presets")]
enum PendingZipMember<'a> {
    /// Decoded whole; its reservation is held until it is written or dropped.
    Buffered(DecodedZipMember<'a>),
    /// Too large to buffer; the writer streams it from the source at its turn.
    Sequential { index: usize, out_path: std::path::PathBuf, compressed_size: u64 },
}

/// Stops the run when the writer leaves early, including by panic.
///
/// Without it a panicking progress callback would leave decoders waiting in
/// [`ZipByteBudget::acquire`] forever, because nothing else sets the stop flag.
#[cfg(feature = "tool-presets")]
struct ZipWriteStopGuard<'a, 'b> {
    budget: &'a ZipByteBudget,
    stop_after: &'a AtomicUsize,
    receiver: &'b std::sync::mpsc::Receiver<ZipDecodeMessage<'a>>,
    completed: bool,
}

#[cfg(feature = "tool-presets")]
impl Drop for ZipWriteStopGuard<'_, '_> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.budget.stop();
        self.stop_after.fetch_min(0, Ordering::AcqRel);
        // Queued members still hold reservations, and the receiver is not
        // dropped until the scope joins the decoders. Draining here returns
        // their bytes so a decoder blocked on the global gate can wake.
        while self.receiver.try_recv().is_ok() {}
    }
}

/// Consumes decoded members in archive order and writes them to the sink.
///
/// Progress is reported here, in member order, so out-of-order completion can
/// never make the position go backwards. A member larger than the look-ahead
/// is streamed here instead of buffered. The returned count is how many member
/// bodies were written before a stop (zero on success or on any error, since a
/// stopped run discards the payload).
#[cfg(feature = "tool-presets")]
#[expect(
    clippy::too_many_arguments,
    reason = "the ordered writer needs the source for streamed members plus the shared stop, budget, pool, and progress state"
)]
#[expect(
    clippy::too_many_lines,
    reason = "one receive loop handles every message kind and drains in-order writes; splitting it would duplicate the stop and drain state"
)]
fn write_zip_members<'a>(
    bytes: &[u8],
    receiver: &std::sync::mpsc::Receiver<ZipDecodeMessage<'a>>,
    sink: &mut PayloadSink<'_>,
    budget: &'a ZipByteBudget,
    stop_after: &'a AtomicUsize,
    pool: &PackControl,
    tool_id: &str,
    local_cb: Option<&dyn Fn(u64)>,
) -> Result<usize, crate::error::ConductorError> {
    use crate::error::ConductorError;

    let mut guard = ZipWriteStopGuard { budget, stop_after, receiver, completed: false };
    let mut pending: BTreeMap<usize, PendingZipMember<'_>> = BTreeMap::new();
    let mut sequential_archive: Option<zip::ZipArchive<std::io::Cursor<&[u8]>>> = None;
    let mut next_write = 0usize;
    let mut written_members = 0usize;
    let mut bytes_done = 0u64;
    let mut lowest_error: Option<(usize, ConductorError)> = None;
    let mut fatal: Option<ConductorError> = None;
    let mut stopped = false;

    loop {
        if !stopped && pool.is_cancelled() {
            stopped = true;
            budget.stop();
            stop_after.fetch_min(next_write, Ordering::AcqRel);
        }
        let message = match receiver.recv_timeout(ZIP_WRITE_POLL) {
            Ok(message) => message,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        };
        match message {
            ZipDecodeMessage::Member { position, member } => {
                if stopped || position >= stop_after.load(Ordering::Acquire) {
                    // Dropping the member returns its reservation.
                    continue;
                }
                pending.insert(position, PendingZipMember::Buffered(member));
            }
            ZipDecodeMessage::Sequential { position, index, out_path, compressed_size } => {
                if stopped || position >= stop_after.load(Ordering::Acquire) {
                    continue;
                }
                pending.insert(
                    position,
                    PendingZipMember::Sequential { index, out_path, compressed_size },
                );
            }
            ZipDecodeMessage::Failed { position, error } => {
                if lowest_error.as_ref().is_none_or(|(lowest, _)| position < *lowest) {
                    lowest_error = Some((position, error));
                }
                stop_after.fetch_min(position, Ordering::AcqRel);
                stopped = true;
                budget.stop();
            }
            ZipDecodeMessage::Fatal { error } => {
                if fatal.is_none() {
                    fatal = Some(error);
                }
                stopped = true;
                budget.stop();
                stop_after.fetch_min(0, Ordering::AcqRel);
            }
        }
        while !stopped {
            let Some(member) = pending.remove(&next_write) else { break };
            let outcome = match member {
                PendingZipMember::Buffered(member) => {
                    write_decoded_member(sink, &member, &mut bytes_done, local_cb)
                }
                PendingZipMember::Sequential { index, out_path, compressed_size } => {
                    write_sequential_member(
                        bytes,
                        &mut sequential_archive,
                        index,
                        &out_path,
                        compressed_size,
                        sink,
                        &mut bytes_done,
                        local_cb,
                        pool,
                        stop_after,
                        next_write,
                        tool_id,
                    )
                }
            };
            if let Err(error) = outcome {
                lowest_error = Some((next_write, error));
                stopped = true;
                budget.stop();
                stop_after.fetch_min(next_write, Ordering::AcqRel);
            } else {
                written_members += 1;
            }
            next_write += 1;
        }
    }
    // Every remaining member (and its reservation) is dropped here.
    drop(pending);

    guard.completed = true;
    if let Some((_, error)) = lowest_error {
        return Err(error);
    }
    if let Some(error) = fatal {
        return Err(error);
    }
    if pool.is_cancelled() {
        return Err(ConductorError::Workflow(format!(
            "tool {tool_id}: archive processing was cancelled"
        )));
    }
    Ok(written_members)
}

/// Streams one member the writer owns straight into the payload.
///
/// Used for a member larger than the look-ahead, which cannot be buffered
/// whole: it is read one chunk at a time, so memory stays at one chunk no
/// matter what the central directory declares.
#[cfg(feature = "tool-presets")]
#[expect(
    clippy::too_many_arguments,
    reason = "the sequential fallback threads the writer's state through one call; a context struct would obscure which values it advances"
)]
fn write_sequential_member<'a>(
    bytes: &'a [u8],
    archive_slot: &mut Option<zip::ZipArchive<std::io::Cursor<&'a [u8]>>>,
    index: usize,
    out_path: &std::path::Path,
    compressed_size: u64,
    sink: &mut PayloadSink<'_>,
    bytes_done: &mut u64,
    local_cb: Option<&dyn Fn(u64)>,
    pool: &PackControl,
    stop_after: &AtomicUsize,
    position: usize,
    tool_id: &str,
) -> Result<(), crate::error::ConductorError> {
    use crate::error::ConductorError;

    let archive = match archive_slot {
        Some(archive) => archive,
        None => archive_slot.insert(
            zip::ZipArchive::new(std::io::Cursor::new(bytes))
                .map_err(|e| ConductorError::Workflow(format!("ZIP open error: {e}")))?,
        ),
    };
    let mut file = archive
        .by_index(index)
        .map_err(|e| ConductorError::Workflow(format!("ZIP entry error: {e}")))?;
    let declared = file.size();
    sink.start_file(out_path)?;
    let mut buffer = vec![0u8; read_chunk_len()];
    let mut read = 0u64;
    let mut written = 0u64;
    loop {
        if pool.is_cancelled() || position >= stop_after.load(Ordering::Acquire) {
            return Err(ConductorError::Workflow(format!(
                "tool {tool_id}: archive processing was cancelled"
            )));
        }
        let len = file
            .read(&mut buffer)
            .map_err(|e| ConductorError::io("read zip entry", out_path, e))?;
        if len == 0 {
            break;
        }
        read += len as u64;
        if read > declared {
            return Err(ConductorError::Workflow(format!(
                "tool {tool_id}: ZIP member {index} '{}' expands past its declared size ({declared} bytes)",
                out_path.display()
            )));
        }
        sink.write_chunk(&buffer[..len])?;
        written += len as u64;
        let estimate = written
            .saturating_mul(compressed_size)
            .checked_div(declared)
            .unwrap_or(compressed_size);
        if let Some(cb) = local_cb {
            cb(*bytes_done + estimate);
        }
    }
    *bytes_done += compressed_size;
    if let Some(cb) = local_cb {
        cb(*bytes_done);
    }
    Ok(())
}

/// Writes one decoded member to the payload, reporting its proportional
/// compressed position and then its exact compressed total.
#[cfg(feature = "tool-presets")]
fn write_decoded_member(
    sink: &mut PayloadSink<'_>,
    member: &DecodedZipMember<'_>,
    bytes_done: &mut u64,
    local_cb: Option<&dyn Fn(u64)>,
) -> Result<(), crate::error::ConductorError> {
    sink.start_file(&member.out_path)?;
    let decompressed = member.bytes.len() as u64;
    let compressed = member.compressed_size;
    let mut written = 0u64;
    for chunk in member.bytes.chunks(read_chunk_len()) {
        sink.write_chunk(chunk)?;
        written += chunk.len() as u64;
        let estimate =
            written.saturating_mul(compressed).checked_div(decompressed).unwrap_or(compressed);
        if let Some(cb) = local_cb {
            cb(*bytes_done + estimate);
        }
    }
    *bytes_done += compressed;
    if let Some(cb) = local_cb {
        cb(*bytes_done);
    }
    Ok(())
}

#[cfg(feature = "tool-presets")]
fn pack_tar_gz(
    bytes: &[u8],
    sink: &mut PayloadSink<'_>,
    strip_components: u8,
    tool_id: &str,
    local_cb: Option<&dyn Fn(u64)>,
    pool: &PackControl,
) -> Result<usize, crate::error::ConductorError> {
    pack_tar_gz_with_limits(
        bytes,
        sink,
        strip_components,
        tool_id,
        local_cb,
        pool,
        pool.cpu_parallelism().max(1),
        TAR_LOOKAHEAD_BYTES,
        None,
    )
}

/// [`pack_tar_gz`] with an explicit worker count, look-ahead, and hook.
///
/// The seam exists so a test can bound the run deterministically; production
/// always passes the pool's CPU parallelism, the default look-ahead, and no
/// hook.
#[cfg(feature = "tool-presets")]
#[expect(
    clippy::too_many_arguments,
    reason = "the tar pipeline passes source bytes, sink, layout, progress, pool, worker bound, look-ahead, and a test hook explicitly; grouping them would hide the production/test seam"
)]
fn pack_tar_gz_with_limits(
    bytes: &[u8],
    sink: &mut PayloadSink<'_>,
    strip_components: u8,
    tool_id: &str,
    local_cb: Option<&dyn Fn(u64)>,
    pool: &PackControl,
    workers: usize,
    budget_bytes: u64,
    prepare_hook: TarPrepareHook<'_>,
) -> Result<usize, crate::error::ConductorError> {
    let total_compressed = bytes.len() as u64;
    let consumed = AtomicU64::new(0);
    let reader = CountingReader {
        cursor: std::io::Cursor::new(bytes),
        bytes_read: &consumed,
        last_cb_pos: AtomicU64::new(0),
        progress_cb: local_cb,
    };
    let decoder = flate2::read::GzDecoder::new(reader);
    let archive = tar::Archive::new(decoder);
    pack_tar_entries_with_limits(
        archive,
        sink,
        &consumed,
        total_compressed,
        strip_components,
        tool_id,
        local_cb,
        pool,
        workers,
        budget_bytes,
        prepare_hook,
    )
}

#[cfg(feature = "tool-presets")]
fn pack_tar_xz(
    bytes: &[u8],
    sink: &mut PayloadSink<'_>,
    strip_components: u8,
    tool_id: &str,
    local_cb: Option<&dyn Fn(u64)>,
    pool: &PackControl,
) -> Result<usize, crate::error::ConductorError> {
    let total_compressed = bytes.len() as u64;
    let consumed = AtomicU64::new(0);
    let reader = CountingReader {
        cursor: std::io::Cursor::new(bytes),
        bytes_read: &consumed,
        last_cb_pos: AtomicU64::new(0),
        progress_cb: local_cb,
    };
    let decoder = xz2::read::XzDecoder::new(reader);
    let archive = tar::Archive::new(decoder);
    pack_tar_entries(
        archive,
        sink,
        &consumed,
        total_compressed,
        strip_components,
        tool_id,
        local_cb,
        pool,
    )
}

// ---------------------------------------------------------------------------
// File finding helpers
// ---------------------------------------------------------------------------

/// Searches for an executable named `{tool_id}` or `{tool_id}.exe` inside
/// `os_dir` and returns its path relative to `os_dir`.
#[cfg(test)]
#[cfg(feature = "tool-presets")]
fn find_os_executable(os_dir: &std::path::Path, tool_id: &str) -> Option<String> {
    let candidates = [tool_id.to_string(), format!("{tool_id}.exe")];
    for name in &candidates {
        if let Some(rel) = find_file_relative(os_dir, os_dir, name) {
            return Some(wire_path(&rel));
        }
    }
    None
}

/// Renders a relative filesystem path as a wire path: its components joined
/// with `/`, never the host separator.
///
/// The executable path is a wire format, not a host path: it is prepended with
/// an OS label and embedded in `os_exec_paths`, the payload README table, the
/// generated dotenv, and each step's OS-conditional command selector, all of
/// which are consumed on every platform (and split on `/`). `Path` renders `\`
/// on Windows, so joining components keeps the wire form stable there.
///
/// The input must be relative; callers pass payload-relative paths.
#[cfg(feature = "tool-presets")]
fn wire_path(path: &std::path::Path) -> String {
    path.components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

/// Returns the name a binary source is stored under, applying the layout's
/// executable policy.
///
/// `Canonical` uses the tool id, preserving a `.exe` suffix so the payload
/// stays executable on Windows. `Upstream` keeps the URL basename.
#[cfg(feature = "tool-presets")]
fn canonical_binary_name(tool_id: &str, filename: &str, executable: ExecutableName) -> String {
    match executable {
        ExecutableName::Upstream => filename.to_string(),
        ExecutableName::Canonical => {
            let is_exe = std::path::Path::new(filename)
                .extension()
                .is_some_and(|extension| extension.eq_ignore_ascii_case("exe"));
            if is_exe { format!("{tool_id}.exe") } else { tool_id.to_string() }
        }
    }
}

/// Applies the layout's executable-name policy to a packed executable path.
///
/// `Canonical` names the executable after the tool id (a `.exe` suffix is
/// preserved); `Upstream` keeps the archive name. The payload is written in
/// one pass, so there is no tree to rename in: this returns the wire path the
/// payload entry has. The member-name match only accepts `{tool_id}` or
/// `{tool_id}.exe`, so the policy is a no-op today; it stays here for a finder
/// that can match a differently named executable.
#[cfg(feature = "tool-presets")]
fn canonical_exec_path(exec_path: String, tool_id: &str, executable: ExecutableName) -> String {
    if executable == ExecutableName::Upstream {
        return exec_path;
    }
    let is_exe = std::path::Path::new(&exec_path)
        .extension()
        .is_some_and(|extension| extension.eq_ignore_ascii_case("exe"));
    let desired = if is_exe { format!("{tool_id}.exe") } else { tool_id.to_string() };
    let canonical = match std::path::Path::new(&exec_path).parent() {
        Some(parent) if !parent.as_os_str().is_empty() => wire_path(&parent.join(&desired)),
        _ => desired,
    };
    debug_assert_eq!(
        canonical, exec_path,
        "canonical_exec_path must be a no-op while the member matcher only accepts \
         {{tool_id}} or {{tool_id}}.exe; a wider matcher must update this policy"
    );
    canonical
}

/// Recursively searches for a file with the given name, returning its path
/// relative to `root`.
#[cfg(test)]
#[cfg(feature = "tool-presets")]
fn find_file_relative(
    root: &std::path::Path,
    dir: &std::path::Path,
    target: &str,
) -> Option<std::path::PathBuf> {
    for entry in std::fs::read_dir(dir).ok()? {
        let entry = entry.ok()?;
        let path = entry.path();
        if path.is_dir() {
            if let found @ Some(_) = find_file_relative(root, &path, target) {
                return found;
            }
        } else if path.file_name().and_then(|n| n.to_str()) == Some(target) {
            return path.strip_prefix(root).ok().map(std::path::Path::to_path_buf);
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[cfg(feature = "tool-presets")]
mod tests {
    use std::io::Write;

    use mediapm_cas::{CasApi, Hash, InMemoryCas};

    use super::*;

    // ── Bridges from the old extraction signatures ──────────────────
    //
    // The progress tests below only observe callbacks; extraction now writes
    // into the payload sink, so these bridges take no target directory.

    fn extract_zip(
        bytes: &[u8],
        strip: u8,
        tool_id: &str,
        cb: Option<&dyn Fn(u64)>,
    ) -> Result<usize, crate::error::ConductorError> {
        let layout =
            ArchiveLayout { strip_components: strip, executable: ExecutableName::Upstream };
        pack_archive(bytes, Some(ARCHIVE_ZIP), layout, tool_id, cb, None, &PackControl::isolated())
            .map(|packed| packed.skipped_entries)
    }

    fn extract_tar_gz(
        bytes: &[u8],
        strip: u8,
        tool_id: &str,
        cb: Option<&dyn Fn(u64)>,
    ) -> Result<usize, crate::error::ConductorError> {
        let layout =
            ArchiveLayout { strip_components: strip, executable: ExecutableName::Upstream };
        pack_archive(
            bytes,
            Some(ARCHIVE_TAR_GZ),
            layout,
            tool_id,
            cb,
            None,
            &PackControl::isolated(),
        )
        .map(|packed| packed.skipped_entries)
    }

    fn extract_tar_xz(
        bytes: &[u8],
        strip: u8,
        tool_id: &str,
        cb: Option<&dyn Fn(u64)>,
    ) -> Result<usize, crate::error::ConductorError> {
        let layout =
            ArchiveLayout { strip_components: strip, executable: ExecutableName::Upstream };
        pack_archive(
            bytes,
            Some(ARCHIVE_TAR_XZ),
            layout,
            tool_id,
            cb,
            None,
            &PackControl::isolated(),
        )
        .map(|packed| packed.skipped_entries)
    }

    fn extract_archive(
        bytes: &[u8],
        format: Option<&str>,
        layout: ArchiveLayout,
        tool_id: &str,
        cb: Option<&dyn Fn(u64)>,
    ) -> Result<usize, crate::error::ConductorError> {
        pack_archive(bytes, format, layout, tool_id, cb, None, &PackControl::isolated())
            .map(|packed| packed.skipped_entries)
    }

    // ── Synthetic archive helpers ─────────────────────────────────────

    fn synthetic_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
        use zip::write::SimpleFileOptions;
        let cursor = std::io::Cursor::new(Vec::new());
        let mut writer = zip::ZipWriter::new(cursor);
        let options = SimpleFileOptions::default();
        for (name, content) in entries {
            writer.start_file(*name, options).unwrap();
            writer.write_all(content).unwrap();
        }
        let cursor = writer.finish().unwrap();
        cursor.into_inner()
    }

    /// Builds a stored ZIP whose entry name bytes are `raw_name`.
    ///
    /// The writer only accepts UTF-8 names, so an ASCII placeholder of the
    /// same length is patched in both headers after the archive is finished.
    fn synthetic_zip_with_raw_name(raw_name: &[u8]) -> Vec<u8> {
        let placeholder = "x".repeat(raw_name.len());
        let mut bytes = synthetic_zip(&[(&placeholder, &[0u8; 4])]);
        let mut patched = 0;
        for start in 0..=bytes.len() - raw_name.len() {
            if &bytes[start..start + raw_name.len()] == placeholder.as_bytes() {
                bytes[start..start + raw_name.len()].copy_from_slice(raw_name);
                patched += 1;
            }
        }
        assert_eq!(patched, 2, "the name sits in the local and central headers");
        bytes
    }

    /// Rewrites the uncompressed size both headers declare for `name`.
    ///
    /// A central directory can lie about a member's size; patching it is the
    /// only way to build that archive without a hand-rolled ZIP writer.
    fn patch_zip_declared_size(zip: &mut [u8], name: &str, declared: u32) {
        let mut patched = 0;
        let mut offset = 0;
        while offset + 4 <= zip.len() {
            let signature = &zip[offset..offset + 4];
            let (name_at, size_at, name_len_at) = if signature == b"PK\x03\x04" {
                (30, 22, 26)
            } else if signature == b"PK\x01\x02" {
                (46, 24, 28)
            } else {
                offset += 1;
                continue;
            };
            let name_len = usize::from(u16::from_le_bytes([
                zip[offset + name_len_at],
                zip[offset + name_len_at + 1],
            ]));
            if zip.get(offset + name_at..offset + name_at + name_len) == Some(name.as_bytes()) {
                zip[offset + size_at..offset + size_at + 4]
                    .copy_from_slice(&declared.to_le_bytes());
                patched += 1;
            }
            offset += 4;
        }
        assert_eq!(patched, 2, "the size sits in the local and central headers");
    }

    fn synthetic_tar_gz(entries: &[(&str, &[u8])]) -> Vec<u8> {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        let buf = Vec::new();
        let encoder = GzEncoder::new(buf, Compression::fast());
        let mut tar = tar::Builder::new(encoder);
        for (name, content) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_path(name).unwrap();
            header.set_size(content.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            tar.append(&header, *content).unwrap();
        }
        let encoder = tar.into_inner().unwrap();
        encoder.finish().unwrap()
    }

    /// Simple deterministic pseudo-random buffer for creating hard-to-compress
    /// data, so compressed size stays close to uncompressed size during
    /// sub-entry progress tests.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "xorshift PRNG deliberately emits the low byte of state"
    )]
    fn pseudo_random_buffer(size: usize) -> Vec<u8> {
        let mut data = vec![0u8; size];
        let mut state: u64 = 123_456_789;
        for byte in &mut data {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *byte = state as u8;
        }
        data
    }

    fn synthetic_tar_xz(entries: &[(&str, &[u8])]) -> Vec<u8> {
        use xz2::write::XzEncoder;
        let buf = Vec::new();
        let encoder = XzEncoder::new(buf, 6);
        let mut tar = tar::Builder::new(encoder);
        for (name, content) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_path(name).unwrap();
            header.set_size(content.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            tar.append(&header, *content).unwrap();
        }
        let encoder = tar.into_inner().unwrap();
        encoder.finish().unwrap()
    }

    /// One member of a synthetic tar archive, with its tar entry type.
    struct SyntheticTarMember<'a> {
        name: &'a str,
        entry_type: tar::EntryType,
        body: &'a [u8],
        link_target: Option<&'a str>,
    }

    /// Builds a gzip-compressed tar archive whose members keep the entry type
    /// the caller asks for, so a test can put a link or a fifo next to a file.
    fn synthetic_tar_gz_members(members: &[SyntheticTarMember<'_>]) -> Vec<u8> {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        let encoder = GzEncoder::new(Vec::new(), Compression::fast());
        let mut tar = tar::Builder::new(encoder);
        for member in members {
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(member.entry_type);
            header.set_path(member.name).unwrap();
            header.set_size(member.body.len() as u64);
            header.set_mode(0o644);
            if let Some(target) = member.link_target {
                header.set_link_name(target).unwrap();
            }
            header.set_cksum();
            tar.append(&header, member.body).unwrap();
        }
        let encoder = tar.into_inner().unwrap();
        encoder.finish().unwrap()
    }

    /// Builds a stored ZIP holding `files` plus one Unix symlink entry.
    ///
    /// [`zip::ZipWriter::add_symlink`] is the only writer path that records
    /// `S_IFLNK` in the entry's mode, which is what a real archive's link
    /// entry carries.
    fn synthetic_zip_with_symlink(
        files: &[(&str, &[u8])],
        link_name: &str,
        target: &str,
    ) -> Vec<u8> {
        use zip::write::SimpleFileOptions;
        let cursor = std::io::Cursor::new(Vec::new());
        let mut writer = zip::ZipWriter::new(cursor);
        for (name, content) in files {
            let options = SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Stored)
                .system(zip::System::Unix)
                .unix_permissions(0o755);
            writer.start_file(*name, options).unwrap();
            writer.write_all(content).unwrap();
        }
        writer
            .add_symlink(link_name, target, SimpleFileOptions::default().system(zip::System::Unix))
            .unwrap();
        writer.finish().unwrap().into_inner()
    }

    const EXEC_BYTES: &[u8] = b"#!/bin/sh\necho mocked\n";

    // ── infer_archive_format ──────────────────────────────────────────

    #[test]
    fn infer_format_from_url_extension() {
        assert_eq!(infer_archive_format("https://example.com/tool.tar.xz"), Some(ARCHIVE_TAR_XZ));
        assert_eq!(infer_archive_format("https://example.com/tool.tar.gz"), Some(ARCHIVE_TAR_GZ));
        assert_eq!(infer_archive_format("https://example.com/tool.tgz"), Some(ARCHIVE_TAR_GZ));
        assert_eq!(infer_archive_format("https://example.com/tool.zip"), Some(ARCHIVE_ZIP));
        assert_eq!(infer_archive_format("https://example.com/tool"), None);
        assert_eq!(infer_archive_format("https://example.com/tool.exe"), None);
    }

    // ── find_file_relative ────────────────────────────────────────────

    #[test]
    fn find_file_at_root() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let file_path = dir.path().join("sd");
        std::fs::write(&file_path, "").unwrap();
        assert_eq!(
            find_file_relative(dir.path(), dir.path(), "sd"),
            Some(std::path::PathBuf::from("sd"))
        );
    }

    #[test]
    fn find_file_in_nested_dir() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let sub = dir.path().join("bin");
        std::fs::create_dir(&sub).unwrap();
        std::fs::write(sub.join("sd"), "").unwrap();
        assert_eq!(
            find_file_relative(dir.path(), dir.path(), "sd"),
            Some(std::path::PathBuf::from("bin/sd"))
        );
    }

    #[test]
    fn find_file_absent_returns_none() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        assert!(find_file_relative(dir.path(), dir.path(), "nonexistent").is_none());
    }

    // ── find_os_executable ────────────────────────────────────────────

    #[test]
    fn find_os_exec_direct_match() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        std::fs::write(dir.path().join("sd"), "").unwrap();
        assert_eq!(find_os_executable(dir.path(), "sd"), Some("sd".into()));
    }

    #[test]
    fn find_os_exec_finds_exe_variant() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        std::fs::write(dir.path().join("sd.exe"), "").unwrap();
        assert_eq!(find_os_executable(dir.path(), "sd"), Some("sd.exe".into()));
    }

    #[test]
    fn find_os_exec_not_found_returns_none() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        assert!(find_os_executable(dir.path(), "nonexistent").is_none());
    }

    // ── wire_path ────────────────────────────────────────────────────

    #[test]
    fn wire_path_is_component_joined_not_host_rendered() {
        // Redundant separators collapse because the wire path is built from
        // components, never from the host's rendered path string.
        assert_eq!(wire_path(std::path::Path::new("bin//ffmpeg")), "bin/ffmpeg");
        // `Path::join` renders the host separator (`\` on Windows); the wire
        // form that reaches the dotenv, README, and command selector is `/`.
        assert_eq!(wire_path(&std::path::Path::new("bin").join("ffmpeg")), "bin/ffmpeg");
    }

    // ── process_single_source (with InMemoryCas) ─────────────────────

    #[tokio::test]
    async fn process_zip_archive_linux_label() {
        let zip = synthetic_zip(&[("sd", EXEC_BYTES)]);
        let cas = InMemoryCas::default();
        let mut budget = MultiItemBudget::new();
        budget.add_item(0);
        budget.add_item(0);
        let result = process_single_source(
            bytes::Bytes::copy_from_slice(&zip),
            Some(ARCHIVE_ZIP),
            "linux",
            "sd",
            "",
            ArchiveLayout::none(),
            &cas,
            &budget,
            0usize,
            2usize,
            &TaskPool::new(),
            None,
            &Arc::new(Mutex::new(0)),
            2u64,
            &Arc::new(AtomicU64::new(1)),
            &{
                let mut cas_budget = MultiItemBudget::new();
                cas_budget.add_item(u64::MAX);
                cas_budget
            },
            0,
            &Mutex::new(0),
            &AtomicU64::new(1),
            1,
        )
        .await
        .unwrap();
        assert_eq!(result.content_map.len(), 1);
        assert!(result.content_map.contains_key("linux/"));
        assert_eq!(result.exec_path, "sd");
    }

    #[tokio::test]
    async fn process_tar_gz_archive_macos_label() {
        let tgz = synthetic_tar_gz(&[("sd", EXEC_BYTES)]);
        let cas = InMemoryCas::default();
        let mut budget = MultiItemBudget::new();
        budget.add_item(0);
        budget.add_item(0);
        let result = process_single_source(
            bytes::Bytes::copy_from_slice(&tgz),
            Some(ARCHIVE_TAR_GZ),
            "macos",
            "sd",
            "",
            ArchiveLayout::none(),
            &cas,
            &budget,
            0usize,
            2usize,
            &TaskPool::new(),
            None,
            &Arc::new(Mutex::new(0)),
            2u64,
            &Arc::new(AtomicU64::new(1)),
            &{
                let mut cas_budget = MultiItemBudget::new();
                cas_budget.add_item(u64::MAX);
                cas_budget
            },
            0,
            &Mutex::new(0),
            &AtomicU64::new(1),
            1,
        )
        .await
        .unwrap();
        assert_eq!(result.content_map.len(), 1);
        assert!(result.content_map.contains_key("macos/"));
        assert_eq!(result.exec_path, "sd");
    }

    #[tokio::test]
    async fn process_tar_xz_archive_windows_label() {
        let txz = synthetic_tar_xz(&[("sd.exe", EXEC_BYTES)]);
        let cas = InMemoryCas::default();
        let mut budget = MultiItemBudget::new();
        budget.add_item(0);
        budget.add_item(0);
        let result = process_single_source(
            bytes::Bytes::copy_from_slice(&txz),
            Some(ARCHIVE_TAR_XZ),
            "windows",
            "sd",
            "",
            ArchiveLayout::none(),
            &cas,
            &budget,
            0usize,
            2usize,
            &TaskPool::new(),
            None,
            &Arc::new(Mutex::new(0)),
            2u64,
            &Arc::new(AtomicU64::new(1)),
            &{
                let mut cas_budget = MultiItemBudget::new();
                cas_budget.add_item(u64::MAX);
                cas_budget
            },
            0,
            &Mutex::new(0),
            &AtomicU64::new(1),
            1,
        )
        .await
        .unwrap();
        assert_eq!(result.content_map.len(), 1);
        assert!(result.content_map.contains_key("windows/"));
        assert_eq!(result.exec_path, "sd.exe");
    }

    #[tokio::test]
    async fn process_binary_format_produces_file_entry() {
        let cas = InMemoryCas::default();
        let payload = b"#!/bin/sh\necho payload\n";
        let mut budget = MultiItemBudget::new();
        budget.add_item(0);
        let result = process_single_source(
            bytes::Bytes::copy_from_slice(payload),
            None,
            "linux",
            "echo",
            "echo",
            ArchiveLayout::none(),
            &cas,
            &budget,
            0usize,
            1usize,
            &TaskPool::new(),
            None,
            &Arc::new(Mutex::new(0)),
            1u64,
            &Arc::new(AtomicU64::new(1)),
            &{
                let mut cas_budget = MultiItemBudget::new();
                cas_budget.add_item(u64::MAX);
                cas_budget
            },
            0,
            &Mutex::new(0),
            &AtomicU64::new(1),
            1,
        )
        .await
        .unwrap();
        assert_eq!(result.content_map.len(), 1);
        assert!(result.content_map.contains_key("linux/echo"));
        assert_eq!(result.exec_path, "echo");
    }

    /// Tests that a binary download (non-archive) with a URL-derived filename
    /// different from the tool id is CAS-imported correctly and that the
    /// content-map hash points to retrievable original bytes.
    #[tokio::test]
    async fn process_binary_with_url_derived_filename_cas_roundtrip() {
        let cas = InMemoryCas::default();
        let binary_content = b"mock-binary-content-for-cas-test";
        let tool_id = "my-tool";
        let filename = "my-tool-v1.2.3"; // URL-derived, differs from tool_id
        let mut budget = MultiItemBudget::new();
        budget.add_item(0);
        let result = process_single_source(
            bytes::Bytes::copy_from_slice(binary_content),
            None, // no archive format → binary path
            "linux",
            tool_id,
            filename,
            ArchiveLayout::none(),
            &cas,
            &budget,
            0usize,
            1usize,
            &TaskPool::new(),
            None,
            &Arc::new(Mutex::new(0)),
            1u64,
            &Arc::new(AtomicU64::new(1)),
            &{
                let mut cas_budget = MultiItemBudget::new();
                cas_budget.add_item(u64::MAX);
                cas_budget
            },
            0,
            &Mutex::new(0),
            &AtomicU64::new(1),
            1,
        )
        .await
        .expect("process_single_source should succeed for binary");
        assert_eq!(
            result.content_map.len(),
            1,
            "binary import must produce exactly one content_map entry"
        );
        let cmap_key = format!("linux/{filename}");
        let hash_hex = result.content_map.get(&cmap_key).unwrap_or_else(|| {
            panic!(
                "content_map should contain key '{cmap_key}', got keys: {:?}",
                result.content_map.keys().collect::<Vec<_>>()
            )
        });
        // Verify the hash in content_map resolves back to the original bytes.
        let hash = hash_hex.parse::<Hash>().expect("content_map hash must be valid hash string");
        let retrieved = cas.get(hash).await.expect("CAS must contain the hash from content_map");
        assert_eq!(
            retrieved.to_vec(),
            binary_content,
            "CAS round-trip: stored bytes must match original binary content"
        );
        assert_eq!(
            result.exec_path, filename,
            "executable should be URL-derived filename for binary format"
        );
    }

    // ── size_hint_bytes ───────────────────────────────────────────────

    #[test]
    fn sd_provider_sources_have_size_hint_bytes() {
        let fetch = sd::sources();
        for source in &fetch.sources {
            assert!(
                source.size_hint_bytes.is_some(),
                "sd source for {} should have size_hint_bytes",
                source.os
            );
        }
    }

    /// Every builtin provider resolves to an empty source list.
    ///
    /// A builtin's implementation is code the host runs, not bytes to place in
    /// a sandbox, so it has no per-OS slots to describe — and therefore no size
    /// hint either. The provider module and the tool id it answers for stay, so
    /// a document that declares the builtin still resolves.
    #[test]
    fn builtin_providers_have_no_sources() {
        for (name, fetch) in [
            ("echo", echo::sources()),
            ("archive", archive::sources()),
            ("export", export::sources()),
            ("fs", fs::sources()),
            ("import", import::sources()),
        ] {
            assert_eq!(fetch.tool_id, name, "the provider must answer under its own tool id");
            assert!(fetch.sources.is_empty(), "{name} is a builtin, so it has no payload");
        }
    }

    // ── fetch suffix_expected ─────────────────────────────────────

    #[tokio::test]
    async fn fetch_progress_uses_size_hint_bytes_when_expected_size_none() {
        use crate::cache::CacheDomainConfig;
        let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = crate::cache::Cache::open(
            cache_root.path(),
            &[CacheDomainConfig {
                domain: "download".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: crate::cache::ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open Cache with download domain");

        let cache = crate::cache_user_level::UserLevelCache::from_cache(cache);

        // Pre-seed cache with small bytes under fake URLs.
        cache.store_bytes("download", "mock://a", &[0u8; 50]).await;
        cache.store_bytes("download", "mock://b", &[1u8; 30]).await;

        let fetch = ResolvedToolFetch {
            tool_id: "test".to_string(),
            sources: vec![
                ResolvedSource {
                    os: "linux".to_string(),
                    arch: host_arch_label(),
                    producer: SourceProducer::Fetch { urls: vec!["mock://a".to_string()] },
                    expected_size: None,
                    size_hint_bytes: None,
                    identity: None,
                    layout: ArchiveLayout::none(),
                },
                ResolvedSource {
                    os: "macos".to_string(),
                    arch: host_arch_label(),
                    producer: SourceProducer::Fetch { urls: vec!["mock://b".to_string()] },
                    expected_size: None,
                    size_hint_bytes: Some(500),
                    identity: None,
                    layout: ArchiveLayout::none(),
                },
            ],
        };

        let snapshots: Arc<std::sync::Mutex<Vec<ProviderProgressSnapshot>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let snap_clone = Arc::clone(&snapshots);
        let cb: ProviderProgressCallback = Arc::new(move |snap| {
            snap_clone.lock().unwrap().push(snap);
        });

        let _downloaded =
            fetch_tool_sources(&fetch, &cache, "download", Some(cb), &TaskPool::new())
                .await
                .expect("fetch should succeed with cached data");

        let all = snapshots.lock().unwrap().clone();
        assert!(!all.is_empty(), "should have recorded at least one snapshot");

        // The first snapshot total should include size_hint_bytes for the
        // remaining (unprocessed) source, not just completed bytes.
        // Source 0 (processed): 50 actual bytes, expected_size=None.
        // Source 1 (remaining): size_hint_bytes=Some(500).
        // Total = 50 + 500 = 550.
        let first_total = all[0].bytes.1;
        assert!(
            first_total > 80,
            "first snapshot total {first_total} should include size_hint_bytes fallback "
        );

        let mut prev_pos = 0u64;
        let mut prev_items = 0u64;
        for (i, snap) in all.iter().enumerate() {
            let pos = snap.bytes.0;
            let tot = snap.bytes.1;
            assert!(pos >= prev_pos, "position decreased at snapshot {i}: {pos} < {prev_pos}");
            assert!(pos <= tot, "position {pos} exceeds total {tot} at snapshot {i}");
            assert!(
                snap.items.0 >= prev_items,
                "items counter decreased at snapshot {i}: {} < {prev_items}",
                snap.items.0
            );
            prev_pos = pos;
            prev_items = snap.items.0;
        }
        assert_eq!(prev_items, 2, "two cached sources must both be counted as completed");
        cache.shutdown().await;
    }

    // ── Regression: cache key using actual URL ───────────────────────

    /// Regression test: content cache key must be the actual URL used, not
    /// blindly `urls[0]`.  When the first URL in the list is NOT cached but
    /// a later URL IS cached, `fetch_tool_sources` must find the cached data
    /// via the later URL.
    ///
    /// Before the fix, the cache key was hardcoded to `urls[0]`, so a source
    /// with `urls = ["a", "b"]` where only "b" is cached would not hit the
    /// cache — it would fall through to network download (and fail in tests).
    #[tokio::test]
    async fn fetch_cache_key_uses_actual_url_not_first_url() {
        use crate::cache::CacheDomainConfig;
        let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = crate::cache::Cache::open(
            cache_root.path(),
            &[CacheDomainConfig {
                domain: "download".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: crate::cache::ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open Cache with download domain");
        let cache = crate::cache_user_level::UserLevelCache::from_cache(cache);

        // Pre-seed cache with data under URL "b" only (not URL "a").
        let cached_data = b"cached-content-from-url-b";
        cache.store_bytes("download", "mock://b", cached_data).await;

        let fetch = ResolvedToolFetch {
            tool_id: "regression-test".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: host_arch_label(),
                producer: SourceProducer::Fetch {
                    // "a" is not cached, "b" is cached — old code would miss
                    // on "a" and fail.
                    urls: vec!["mock://a".to_string(), "mock://b".to_string()],
                },
                expected_size: Some(cached_data.len() as u64),
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };

        let result = fetch_tool_sources(&fetch, &cache, "download", None, &TaskPool::new())
            .await
            .expect("fetch should succeed via cached URL 'b'");

        assert_eq!(result.cached_count, 1, "exactly one source should be served from cache");
        assert_eq!(result.entries.len(), 1, "should have exactly one entry");
        assert_eq!(
            &result.entries[0].bytes[..],
            &cached_data[..],
            "returned bytes should match cached content from URL 'b'"
        );
        cache.shutdown().await;
    }

    // ── Finalizing during the cache-store tail ───────────────────────

    /// The fetch phase reads Finalizing, with the source still uncounted,
    /// once the download stream ends and before its cache store has run; the
    /// source is counted complete only after the store returns.
    ///
    /// The cache's store is the tail of a source future, and the concrete
    /// user-level cache offers no injectable blocking store, so the test parks
    /// the source future from the progress callback: the callback runs
    /// synchronously on that future, immediately after the last measured
    /// chunk and before `cache.store_bytes`, and it does not return until the
    /// test releases it. The cache entry count captured with each snapshot
    /// proves the ordering: zero while parked, one only at the snapshot that
    /// counts the source.
    ///
    /// The parked callback blocks its thread, so the fetch future runs on a
    /// dedicated thread with its own runtime; the test thread stays free to
    /// observe the park, assert, and release it. Every cross-thread wait is
    /// bounded, so a regression fails the test instead of hanging it.
    #[tokio::test]
    async fn fetch_is_finalizing_before_the_cache_store_and_counts_after_it() {
        use std::sync::Mutex as StdMutex;
        use std::sync::mpsc;
        use std::time::Duration;

        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let payload = vec![7u8; 64 * 1024];
        Mock::given(method("GET"))
            .and(path("/tool.bin"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(payload.clone()))
            .mount(&server)
            .await;

        let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = crate::cache::Cache::open(
            cache_root.path(),
            &[crate::cache::CacheDomainConfig {
                domain: "download".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: crate::cache::ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open Cache with download domain");
        let cache = crate::cache_user_level::UserLevelCache::from_cache(cache);

        let fetch = ResolvedToolFetch {
            tool_id: "finalizing-test".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: host_arch_label(),
                producer: SourceProducer::Fetch {
                    urls: vec![format!("{}/tool.bin", server.uri())],
                },
                expected_size: Some(payload.len() as u64),
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };

        // Each snapshot with the cache's entry count at the moment it was
        // delivered.
        let recorded: Arc<StdMutex<Vec<(ProviderProgressSnapshot, usize)>>> =
            Arc::new(StdMutex::new(Vec::new()));
        let recorded_cb = Arc::clone(&recorded);
        let cache_cb = cache.clone();
        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        // The callback is `Sync`, and a std receiver is not, so the mutex is
        // what makes the parked wait shareable rather than a data race.
        let release_rx = StdMutex::new(release_rx);
        let parked = std::sync::atomic::AtomicBool::new(false);
        let cb: ProviderProgressCallback = Arc::new(move |snap| {
            recorded_cb.lock().unwrap().push((snap, cache_cb.entry_count("download")));
            if snap.state == ProviderProgressState::Finalizing
                && snap.items == (0, 1)
                && !parked.swap(true, std::sync::atomic::Ordering::AcqRel)
            {
                entered_tx.send(()).expect("the test still waits for the park");
                release_rx.lock().unwrap().recv().expect("the test releases the park");
            }
        });

        // The callback parks synchronously inside the fetch future, so that
        // future must not be polled by the test thread: a dedicated thread
        // with its own current-thread runtime can block without stopping the
        // test from observing and releasing it.
        let (done_tx, done_rx) = mpsc::channel::<Result<usize, String>>();
        let cache_fetch = cache.clone();
        let fetch_thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build the fetch thread runtime");
            let pool = TaskPool::new();
            let result =
                rt.block_on(fetch_tool_sources(&fetch, &cache_fetch, "download", Some(cb), &pool));
            done_tx
                .send(result.map(|downloaded| downloaded.entries.len()).map_err(|e| e.to_string()))
                .expect("the test still waits for the fetch result");
        });

        entered_rx
            .recv_timeout(Duration::from_secs(60))
            .expect("the callback parks at the finalizing snapshot");
        {
            // While parked the store cannot have run: the callback runs before
            // it, so a completed count here would mean the tally moved first.
            let all = recorded.lock().unwrap();
            let (snap, entries) = all.last().expect("the parking snapshot is recorded");
            assert_eq!(
                snap.state,
                ProviderProgressState::Finalizing,
                "the parked snapshot is finalizing: {snap:?}"
            );
            assert_eq!(snap.items, (0, 1), "no source is counted before its store: {snap:?}");
            assert_eq!(
                *entries, 0,
                "the cache store has not run while the source future is parked before it"
            );
        }
        release_tx.send(()).expect("release the parked callback");
        let entry_count = done_rx
            .recv_timeout(Duration::from_secs(60))
            .expect("the fetch finishes once the park is released")
            .expect("the fetch completes once the store runs");
        fetch_thread.join().expect("the fetch thread does not panic");
        assert_eq!(entry_count, 1, "one source, one entry");

        {
            let all = recorded.lock().unwrap();
            assert_fetch_snapshots_are_finalizing(&all);
        }
        cache.shutdown().await;
    }

    /// Answers the checksum request only once the test releases it,
    /// signalling first that the probe has arrived.
    struct ParkChecksum {
        entered: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
        digest: String,
    }

    impl wiremock::Respond for ParkChecksum {
        fn respond(&self, _request: &wiremock::Request) -> wiremock::ResponseTemplate {
            if let Some(entered) = self.entered.lock().unwrap().take() {
                entered.send(()).expect("the test waits for the checksum probe");
            }
            self.release.lock().unwrap().recv().expect("the test releases the checksum probe");
            wiremock::ResponseTemplate::new(200).set_body_string(self.digest.clone())
        }
    }

    /// The checksum probe is the tail of a source future: it runs after the
    /// download stream ends and before the phase can report Finalizing, so
    /// while the `.sha256` sibling is unanswered the bytes are complete but
    /// the phase is still Active and the source is uncounted.
    ///
    /// The sibling response is parked inside the mock server: the test waits
    /// for the probe to arrive, asserts the recorded state, then answers it.
    /// Moving the probe after `finish_fetch_measured_work` would record a
    /// Finalizing snapshot while it is parked, and counting the source before
    /// the probe would record items (1, 1).
    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "synchronization test keeps the fetch/park/observe sequence in one place"
    )]
    async fn checksum_runs_after_the_stream_and_before_the_phase_finishes() {
        use std::sync::Mutex as StdMutex;
        use std::sync::mpsc;
        use std::time::Duration;

        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let payload = vec![7u8; 64 * 1024];
        Mock::given(method("GET"))
            .and(path("/tool.bin"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(payload.clone()))
            .mount(&server)
            .await;
        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        Mock::given(method("GET"))
            .and(path("/tool.bin.sha256"))
            .respond_with(ParkChecksum {
                entered: StdMutex::new(Some(entered_tx)),
                release: StdMutex::new(release_rx),
                digest: stream_sha256_hex(&payload),
            })
            .mount(&server)
            .await;

        let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = crate::cache::Cache::open(
            cache_root.path(),
            &[crate::cache::CacheDomainConfig {
                domain: "download".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: crate::cache::ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("open Cache with download domain");
        let cache = crate::cache_user_level::UserLevelCache::from_cache(cache);

        let fetch = ResolvedToolFetch {
            tool_id: "checksum-test".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: host_arch_label(),
                producer: SourceProducer::Fetch {
                    urls: vec![format!("{}/tool.bin", server.uri())],
                },
                expected_size: Some(payload.len() as u64),
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };

        let snapshots: Arc<std::sync::Mutex<Vec<ProviderProgressSnapshot>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let snap_clone = Arc::clone(&snapshots);
        let cb: Option<ProviderProgressCallback> =
            Some(Arc::new(move |snap| snap_clone.lock().unwrap().push(snap)));

        // The parked response blocks the fetch future inside the checksum
        // probe, so that future runs on a dedicated thread with its own
        // current-thread runtime while the test thread observes it.
        let (done_tx, done_rx) = mpsc::channel::<Result<usize, String>>();
        let cache_fetch = cache.clone();
        let fetch_thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build the fetch thread runtime");
            let pool = TaskPool::new();
            let result =
                rt.block_on(fetch_tool_sources(&fetch, &cache_fetch, "download", cb, &pool));
            done_tx
                .send(result.map(|downloaded| downloaded.entries.len()).map_err(|e| e.to_string()))
                .expect("the test still waits for the fetch result");
        });

        entered_rx.recv_timeout(Duration::from_secs(60)).expect("the checksum probe arrives");
        {
            let all = snapshots.lock().unwrap();
            let snap = all.last().expect("the stream reported before the checksum probe");
            assert_eq!(
                snap.state,
                ProviderProgressState::Active,
                "the checksum runs before the measured work is declared finished: {snap:?}"
            );
            assert_eq!(
                snap.bytes,
                (payload.len() as u64, payload.len() as u64),
                "the probe runs after the stream ended, so every byte is counted: {snap:?}"
            );
            assert_eq!(
                snap.items,
                (0, 1),
                "the source is not counted before its checksum passes: {snap:?}"
            );
        }
        release_tx.send(()).expect("release the parked checksum probe");
        let entry_count = done_rx
            .recv_timeout(Duration::from_secs(60))
            .expect("the fetch finishes once the checksum answers")
            .expect("the fetch completes once the checksum answers");
        fetch_thread.join().expect("the fetch thread does not panic");
        assert_eq!(entry_count, 1, "one source, one entry");

        let all = snapshots.lock().unwrap().clone();
        let last = all.last().expect("a final snapshot is emitted");
        assert_eq!(last.state, ProviderProgressState::Finalizing, "the phase ends finalizing");
        assert_eq!(last.items, (1, 1), "and the source is counted by it");
        cache.shutdown().await;
    }

    /// Asserts one fetch run's snapshot log is one-way Finalizing, counts a
    /// source only after its store, and ends Finalizing with the final count
    /// matching the cache's entries.
    fn assert_fetch_snapshots_are_finalizing(all: &[(ProviderProgressSnapshot, usize)]) {
        let first_finalizing = all
            .iter()
            .position(|(snap, _)| snap.state == ProviderProgressState::Finalizing)
            .expect("the fetch reports finalizing");
        assert!(
            all[first_finalizing..]
                .iter()
                .all(|(snap, _)| snap.state == ProviderProgressState::Finalizing),
            "finalizing is one-way: no later snapshot returns to active: {all:?}"
        );
        assert!(
            all.iter().all(|(snap, _)| snap.state == ProviderProgressState::Finalizing
                || snap.items.0 < snap.items.1),
            "no source is counted complete while the phase is still active: {all:?}"
        );
        let (last, entries) = all.last().expect("a final snapshot is emitted");
        assert_eq!(
            last.state,
            ProviderProgressState::Finalizing,
            "the last snapshot is finalizing"
        );
        assert_eq!(last.items, (1, 1), "the source is counted by the final snapshot");
        assert_eq!(
            *entries, 1,
            "the cache entry exists at the snapshot that counts the source, so the count follows the store"
        );
    }

    // ── Identity-keyed content cache ─────────────────────────────────

    /// Path of the versioned download the permalink of
    /// [`a_permalink_cached_under_one_identity_is_not_served_under_another`]
    /// redirects to. Requests to it are counted to tell a fresh download from
    /// a cache-served fetch.
    const PERMALINK_DOWNLOAD_PATH: &str = "/download/macos/arm64/1759500000_N-1/ffmpeg.zip";

    /// Fetches one permalink source through the real fetch phase with
    /// `identity` as the source's resolved identity, and returns the payload
    /// bytes together with the number of requests the server received for the
    /// versioned download during the call: `0` when the content cache answered,
    /// `1` when the identity was cold and the payload was downloaded again.
    ///
    /// The count is taken over the versioned download path alone: a cold fetch
    /// also spends requests on the permalink's 302 and on the `.sha256` sibling
    /// probe, so a whole-server delta cannot distinguish "downloaded" from
    /// "served from cache".
    async fn fetch_one_source(
        server: &wiremock::MockServer,
        cache: &crate::cache_user_level::UserLevelCache,
        permalink: &str,
        identity: &str,
    ) -> (Vec<u8>, usize, Option<String>) {
        let before = download_request_count(server).await;
        let fetch = ResolvedToolFetch {
            tool_id: "ffmpeg".to_string(),
            sources: vec![ResolvedSource {
                os: "macos".to_string(),
                arch: "aarch64".to_string(),
                producer: SourceProducer::Fetch { urls: vec![permalink.to_string()] },
                expected_size: None,
                size_hint_bytes: None,
                identity: Some(identity.to_string()),
                layout: ArchiveLayout::none(),
            }],
        };
        let downloaded = fetch_tool_sources(&fetch, cache, "tools", None, &TaskPool::new())
            .await
            .expect("the permalink chain serves");
        let entry = downloaded.entries.first().expect("one source, one entry");
        let bytes = entry.bytes.clone();
        let actual_url = entry.actual_url.clone();
        (bytes.to_vec(), download_request_count(server).await - before, actual_url)
    }

    /// Number of requests the mock server has received for the versioned
    /// download [`PERMALINK_DOWNLOAD_PATH`] names.
    async fn download_request_count(server: &wiremock::MockServer) -> usize {
        server
            .received_requests()
            .await
            .expect("the request recorder is enabled")
            .iter()
            .filter(|request| request.url.path() == PERMALINK_DOWNLOAD_PATH)
            .count()
    }

    /// A permalink's cached payload is stored under its resolved identity, so a
    /// later resolve that names a different build cannot be served the older
    /// build's bytes. Without the identity in the key the entry is found again
    /// and refreshed on every sync, which freezes the payload upstream never
    /// rotates out of the workspace.
    #[tokio::test]
    async fn a_permalink_cached_under_one_identity_is_not_served_under_another() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/redirect/latest/macos/arm64/snapshot/ffmpeg.zip"))
            .respond_with(ResponseTemplate::new(302).insert_header(
                "location",
                format!("{}{PERMALINK_DOWNLOAD_PATH}", server.uri()).as_str(),
            ))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(PERMALINK_DOWNLOAD_PATH))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"build-one".as_slice()))
            .mount(&server)
            .await;

        let (cache, _dir) = open_tools_cache().await;
        let permalink = format!("{}/redirect/latest/macos/arm64/snapshot/ffmpeg.zip", server.uri());

        let (first, first_downloads, _) =
            fetch_one_source(&server, &cache, &permalink, "build-one").await;
        assert_eq!(first, b"build-one");
        assert_eq!(first_downloads, 1, "a cold identity downloads the payload");

        let (same, reuses, served_url) =
            fetch_one_source(&server, &cache, &permalink, "build-one").await;
        assert_eq!(same, b"build-one", "the same identity is served from the cache");
        assert_eq!(reuses, 0, "a warm identity never reaches the server");
        assert_eq!(
            served_url.as_deref(),
            Some(permalink.as_str()),
            "a cache hit reports the requested URL, never the identity-suffixed cache key"
        );

        // The identity moved: the cached entry must not answer for it.
        let (moved_bytes, moved_downloads, _) =
            fetch_one_source(&server, &cache, &permalink, "build-two").await;
        assert_eq!(moved_downloads, 1, "a different identity is a cache miss");
        assert_eq!(moved_bytes, b"build-one", "the miss re-fetches whatever the permalink serves");
        cache.shutdown().await;
    }

    /// A `latest/download` alias is one stable path whose asset is replaced
    /// when upstream rotates, so the resolved build — not the URL — is what
    /// keeps one build's cached bytes from answering for another's. Two tags
    /// on the same URL must therefore be two cache entries, while a source
    /// whose URL is its own identity still keys by the URL alone.
    #[test]
    fn content_cache_key_separates_a_rotated_alias_from_the_url() {
        let url = "https://github.com/FFmpeg-Builds/FFmpeg-Builds/releases/latest/download/\
                   ffmpeg-master-latest-linux64-gpl.tar.xz";
        let build = content_cache_key(url, Some("autobuild-2025-07-15-12-00"));
        let rotated = content_cache_key(url, Some("autobuild-2025-08-01-09-00"));

        assert_ne!(
            build, rotated,
            "a rotated autobuild tag must not be served the previous build's cached bytes"
        );
        assert!(
            build.starts_with(url) && rotated.starts_with(url),
            "the URL stays the key's base, so a cache hit still reports the requested URL"
        );
        assert_eq!(
            content_cache_key(url, None),
            url,
            "a source with no moving target is keyed by its URL alone"
        );
    }

    // ── process_single_source budget tracking ────────────────────────

    #[tokio::test]
    async fn process_single_source_binary_budget_advances_correct_item() {
        let cas = InMemoryCas::default();
        let content = b"binary-content-for-cost-test";
        let mut budget = MultiItemBudget::new();
        budget.add_item(0);
        let completed = Arc::new(Mutex::new(0));
        let _result = process_single_source(
            bytes::Bytes::copy_from_slice(content),
            None,
            "linux",
            "tool",
            "tool",
            ArchiveLayout::none(),
            &cas,
            &budget,
            0usize,
            1usize,
            &TaskPool::new(),
            None,
            &completed,
            1u64,
            &Arc::new(AtomicU64::new(1)),
            &{
                let mut cas_budget = MultiItemBudget::new();
                cas_budget.add_item(u64::MAX);
                cas_budget
            },
            0,
            &Mutex::new(0),
            &AtomicU64::new(1),
            1,
        )
        .await
        .unwrap();
        assert_eq!(
            *completed.lock().unwrap_or_else(std::sync::PoisonError::into_inner),
            1,
            "the binary item completes once"
        );
        let (pos, total) = budget.snap(0);
        assert_eq!(
            pos, total,
            "binary source should advance budget item to completed (pos={pos}, total={total})"
        );
        assert_eq!(total, content.len() as u64);
    }

    #[tokio::test]
    async fn process_single_source_archive_two_items_completed() {
        let content = b"some-content-that-will-be-in-the-archive";
        let zip = synthetic_zip(&[("file.bin", content)]);
        let cas = InMemoryCas::default();
        let mut budget = MultiItemBudget::new();
        budget.add_item(0);
        budget.add_item(0);
        let completed = Arc::new(Mutex::new(0));
        let _result = process_single_source(
            bytes::Bytes::copy_from_slice(&zip),
            Some(ARCHIVE_ZIP),
            "linux",
            "tool",
            "",
            ArchiveLayout::none(),
            &cas,
            &budget,
            0usize,
            2usize,
            &TaskPool::new(),
            None,
            &completed,
            2u64,
            &Arc::new(AtomicU64::new(1)),
            &{
                let mut cas_budget = MultiItemBudget::new();
                cas_budget.add_item(u64::MAX);
                cas_budget
            },
            0,
            &Mutex::new(0),
            &AtomicU64::new(1),
            1,
        )
        .await
        .unwrap();
        assert_eq!(
            *completed.lock().unwrap_or_else(std::sync::PoisonError::into_inner),
            2,
            "both archive items complete once"
        );
        // Item 0 (decompress): pos should == total_compressed
        let (pos0, total0) = budget.snap(0);
        assert_eq!(
            pos0, total0,
            "decompress item should be fully advanced (pos={pos0}, total={total0})"
        );
        assert_eq!(total0, zip.len() as u64);
        // Item 1 (compress): pos should == total (decompressed size)
        let (pos1, total1) = budget.snap(1);
        assert_eq!(
            pos1, total1,
            "compress item should be fully advanced (pos={pos1}, total={total1})"
        );
        assert!(total1 >= content.len() as u64);
    }

    // ── process_single_source progress_cb ─────────────────────

    #[tokio::test]
    async fn process_progress_cb_fires_during_extraction() {
        // Create a tar.gz with multiple large pseudo-random entries so
        // sub-entry callbacks fire per SUB_ENTRY_CHUNK (64 KB) during
        // both decompress and compress.  3 × 200 KB = 600 KB total,
        // which at 64 KB/chunk gives ~9-10 callbacks per item, ~20 total.
        let entries: [(&str, &[u8]); 3] = [
            ("file1.bin", &pseudo_random_buffer(200_000)),
            ("file2.bin", &pseudo_random_buffer(200_000)),
            ("file3.bin", &pseudo_random_buffer(200_000)),
        ];
        let tgz = synthetic_tar_gz(&entries);
        let cas = InMemoryCas::default();
        let mut budget = MultiItemBudget::new();
        budget.add_item(tgz.len() as u64);
        budget.add_item(0); // compress estimate — will be refined

        let snapshots: Arc<std::sync::Mutex<Vec<ProviderProgressSnapshot>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let snap_clone = Arc::clone(&snapshots);
        let cb: ProviderProgressCallback = Arc::new(move |snap| {
            snap_clone.lock().unwrap().push(snap);
        });

        let _result = process_single_source(
            bytes::Bytes::copy_from_slice(&tgz),
            Some(ARCHIVE_TAR_GZ),
            "linux",
            "tool",
            "",
            ArchiveLayout::none(),
            &cas,
            &budget,
            0usize,
            2usize,
            &TaskPool::new(),
            Some(&cb),
            &Arc::new(Mutex::new(0)),
            2u64,
            &Arc::new(AtomicU64::new(1)),
            &{
                let mut cas_budget = MultiItemBudget::new();
                cas_budget.add_item(u64::MAX);
                cas_budget
            },
            0,
            &Mutex::new(0),
            &AtomicU64::new(1),
            1,
        )
        .await
        .unwrap();

        let all = snapshots.lock().unwrap().clone();
        assert!(!all.is_empty(), "should have recorded at least one snapshot");
        assert!(
            all.len() > 2,
            "should have more snapshots than budget items (got {}), per-chunk callbacks must fire",
            all.len()
        );

        // Verify monotonicity and pos ≤ total per phase: the process and CAS
        // phases own separate byte budgets, so their snapshots interleave and
        // only each phase's own sequence has to move forward.
        let mut prev = [0u64; 2];
        for (i, snap) in all.iter().enumerate() {
            let slot = match snap.phase {
                ProviderPhase::Process => 0,
                ProviderPhase::Cas => 1,
                _ => continue,
            };
            let pos = snap.bytes.0;
            let tot = snap.bytes.1;
            assert!(
                pos >= prev[slot],
                "position decreased at snapshot {i} ({:?}): {pos} < {}",
                snap.phase,
                prev[slot]
            );
            assert!(pos <= tot, "position {pos} exceeds total {tot} at snapshot {i}");
            prev[slot] = pos;
        }

        // The CAS arm streams: an intermediate snapshot shows bytes consumed
        // but not all of them, and the last one lands the whole payload. A
        // bar fed from this can never sit full while the import is still
        // reading, nor stop short once it finished.
        let cas_snapshots: Vec<&ProviderProgressSnapshot> =
            all.iter().filter(|snap| snap.phase == ProviderPhase::Cas).collect();
        assert!(!cas_snapshots.is_empty(), "the CAS phase must report progress");
        assert!(
            cas_snapshots.iter().any(|snap| snap.bytes.0 > 0 && snap.bytes.0 < snap.bytes.1),
            "an intermediate CAS snapshot must show partial bytes, got {:?}",
            cas_snapshots.iter().map(|snap| snap.bytes).collect::<Vec<_>>()
        );
        let last = cas_snapshots.last().expect("at least one CAS snapshot");
        assert_eq!(
            last.bytes.0, last.bytes.1,
            "the final CAS snapshot lands the whole payload ({:?})",
            last.bytes
        );
    }

    /// The `[pro]` prefix counts completed budget items. Within one source the
    /// decompress and compress callbacks interleave (a member is written before
    /// its compressed bytes are counted), so the reported count must never step
    /// back from N+1 to N.
    #[tokio::test]
    async fn process_item_count_is_monotone_within_a_source() {
        let entries: [(&str, &[u8]); 3] =
            [("a.bin", &[0u8; 100]), ("b.bin", &[1u8; 200]), ("c.bin", &[2u8; 300])];
        let zip = synthetic_zip(&entries);
        let cas = InMemoryCas::default();
        let mut budget = MultiItemBudget::new();
        budget.add_item(zip.len() as u64);
        budget.add_item(0);

        let snapshots: Arc<std::sync::Mutex<Vec<ProviderProgressSnapshot>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let snap_clone = Arc::clone(&snapshots);
        let cb: ProviderProgressCallback = Arc::new(move |snap| {
            snap_clone.lock().unwrap().push(snap);
        });

        let _ = process_single_source(
            bytes::Bytes::copy_from_slice(&zip),
            Some(ARCHIVE_ZIP),
            "linux",
            "tool",
            "",
            ArchiveLayout::none(),
            &cas,
            &budget,
            0,
            2,
            &TaskPool::new(),
            Some(&cb),
            &Arc::new(Mutex::new(0)),
            2,
            &Arc::new(AtomicU64::new(1)),
            &{
                let mut cas_budget = MultiItemBudget::new();
                cas_budget.add_item(u64::MAX);
                cas_budget
            },
            0,
            &Mutex::new(0),
            &AtomicU64::new(1),
            1,
        )
        .await
        .unwrap();

        let all = snapshots.lock().unwrap().clone();
        assert!(!all.is_empty(), "the progress callbacks fired");
        // The CAS phase owns a separate tally (its own items restart at 0), so
        // monotonicity is asserted within the process phase only.
        let mut previous = 0u64;
        for (i, snap) in all.iter().enumerate() {
            if snap.phase != ProviderPhase::Process {
                continue;
            }
            assert!(
                snap.items.0 >= previous,
                "process item count decreased at snapshot {i}: {} < {previous}",
                snap.items.0
            );
            previous = snap.items.0;
        }
        assert_eq!(
            previous, 2,
            "both budget items completed, so the final count is the item count"
        );
    }

    // ── process position ≤ total ───────────────────────────────

    #[tokio::test]
    async fn process_position_never_exceeds_total_with_archive_entries() {
        // Use a large enough pseudo-random buffer so the zip container overhead
        // is negligible compared to the decompressed size.
        let decompressed = pseudo_random_buffer(200_000);
        let zip = synthetic_zip(&[("tool.bin", &decompressed)]);

        let binary_bytes = vec![0u8; 100];

        let downloaded = DownloadedSources {
            tool_id: "test".to_string(),
            entries: vec![
                DownloadedSource {
                    os: "linux".to_string(),
                    arch: "x86_64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/tool.zip".to_string()],
                    },
                    bytes: zip.clone().into(),
                    expected_size: None,
                    actual_url: None,
                    layout: ArchiveLayout::none(),
                },
                DownloadedSource {
                    os: "macos".to_string(),
                    arch: "x86_64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/tool-bin".to_string()],
                    },
                    bytes: binary_bytes.clone().into(),
                    expected_size: Some(100),
                    actual_url: None,
                    layout: ArchiveLayout::none(),
                },
            ],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        };

        let snapshots: Arc<std::sync::Mutex<Vec<ProviderProgressSnapshot>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let snap_clone = Arc::clone(&snapshots);
        let cas = InMemoryCas::default();
        let cb: ProviderProgressCallback = Arc::new(move |snap| {
            snap_clone.lock().unwrap().push(snap);
        });

        let _result = process_tool_sources(&downloaded, &cas, Some(cb), &TaskPool::new())
            .await
            .expect("process should succeed with synthetic entries");

        let all = snapshots.lock().unwrap().clone();
        assert!(!all.is_empty(), "should have recorded at least one snapshot");

        // With per-chunk callbacks, we should have more process snapshots
        // than sources (the archive source fires sub-entry callbacks during
        // decompress and compress, not just once at completion).
        let process_snapshots: Vec<_> =
            all.iter().filter(|s| s.phase == ProviderPhase::Process).collect();
        assert!(
            process_snapshots.len() > downloaded.entries.len(),
            "expected more process snapshots ({}) than sources ({}) — sub-entry callbacks should fire during extraction",
            process_snapshots.len(),
            downloaded.entries.len()
        );

        // Verify monotonicity and pos ≤ total across ALL process snapshots.
        let mut prev_pos = 0u64;
        for (i, snap) in all.iter().enumerate() {
            if snap.phase != ProviderPhase::Process {
                continue;
            }
            let pos = snap.bytes.0;
            let tot = snap.bytes.1;
            assert!(
                pos >= prev_pos,
                "Process position decreased at snapshot {i}: {pos} < {prev_pos}",
            );
            assert!(pos <= tot, "Process position {pos} exceeds total {tot} at snapshot {i}");
            prev_pos = pos;
        }

        // Verify the final snapshot total reflects decompressed cost.
        let final_snap = all.iter().rev().find(|s| s.phase == ProviderPhase::Process).unwrap();
        let final_total = final_snap.bytes.1;
        let compressed_total = (zip.len() + binary_bytes.len()) as u64;
        assert!(
            final_total > compressed_total,
            "final total {final_total} should exceed compressed total {compressed_total} (decompressed cost was not added)"
        );
    }

    /// Two sources resolving to the same `content_map` key must fail loudly
    /// instead of silently overwriting. In a dual-arch slot the key carries an
    /// arch segment, so two archives sharing one OS *and* architecture collide
    /// on `{os}/{arch}/`; the distinct-arch gate lets this mixed set through
    /// (two arches are present), so the per-key duplicate guard is what rejects
    /// the colliding pair. Before this guard the second entry replaced the
    /// first and the tool provisioned with one payload.
    #[tokio::test]
    async fn process_rejects_duplicate_content_map_keys() {
        let first = synthetic_zip(&[("tool.bin", b"first-payload")]);
        let second = synthetic_zip(&[("tool.bin", b"second-payload")]);
        let third = synthetic_zip(&[("tool.bin", b"third-payload")]);

        let downloaded = DownloadedSources {
            tool_id: "test".to_string(),
            entries: vec![
                DownloadedSource {
                    os: "linux".to_string(),
                    arch: "x86_64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/tool-a.zip".to_string()],
                    },
                    bytes: first.into(),
                    expected_size: None,
                    actual_url: None,
                    layout: ArchiveLayout::none(),
                },
                DownloadedSource {
                    os: "linux".to_string(),
                    arch: "x86_64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/tool-b.zip".to_string()],
                    },
                    bytes: second.into(),
                    expected_size: None,
                    actual_url: None,
                    layout: ArchiveLayout::none(),
                },
                DownloadedSource {
                    os: "linux".to_string(),
                    arch: "aarch64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/tool-c.zip".to_string()],
                    },
                    bytes: third.into(),
                    expected_size: None,
                    actual_url: None,
                    layout: ArchiveLayout::none(),
                },
            ],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        };

        let cas = InMemoryCas::default();
        let err = process_tool_sources(&downloaded, &cas, None, &TaskPool::new())
            .await
            .expect_err("duplicate content_map key must be rejected");

        let message = err.to_string();
        assert!(
            message.contains("duplicate content_map key"),
            "error must name the duplicate key problem, got: {message}"
        );
        assert!(
            message.contains("linux/x86_64/"),
            "error must name the colliding arch-segmented key, got: {message}"
        );
    }

    // ── extract helpers ───────────────────────────────────────────────

    #[test]
    fn extract_zip_rejects_tar_xz_bytes() {
        let txz = synthetic_tar_xz(&[("x", &[0u8; 4])]);
        assert!(
            extract_archive(&txz, Some(ARCHIVE_ZIP), ArchiveLayout::none(), "sd", None).is_err()
        );
    }

    /// A member that escapes the destination rejects the whole fetch.
    ///
    /// Every member is validated before any payload entry is written, so the
    /// `Err` itself proves the safe member placed first was never written: no
    /// payload is returned on failure. The error must name the rejected member.
    #[test]
    fn provider_zip_rejects_escaping_member() {
        let bytes = synthetic_zip(&[("inside.txt", b"safe"), ("../outside.txt", b"escape")]);

        let error = pack_archive(
            &bytes,
            Some(ARCHIVE_ZIP),
            ArchiveLayout::none(),
            "test",
            None,
            None,
            &PackControl::isolated(),
        )
        .expect_err("escape must be rejected");

        assert!(
            error.to_string().contains("../outside.txt"),
            "the error must name the rejected member: {error}"
        );
    }

    /// A member name that cannot form a safe relative path rejects the fetch.
    ///
    /// zip 9.5.1 accepts a NUL byte in `name()` but `enclosed_name()` returns
    /// `None` for it (`zip-9.5.1/src/types.rs:381`), so a fallback to the raw
    /// name would hand an undecodable path to the payload writer.
    #[test]
    fn provider_zip_rejects_undecodable_member_name() {
        let bytes = synthetic_zip_with_raw_name(b"bad\0name.txt");

        let error = pack_archive(
            &bytes,
            Some(ARCHIVE_ZIP),
            ArchiveLayout::none(),
            "test",
            None,
            None,
            &PackControl::isolated(),
        )
        .expect_err("NUL name must be rejected");

        assert!(
            error.to_string().contains("unsafe ZIP entry name"),
            "the error must name the name rejection, not a filesystem fallback: {error}"
        );
    }

    #[test]
    fn extract_tar_gz_rejects_zip_bytes() {
        let zip = synthetic_zip(&[("x", &[0u8; 4])]);
        assert!(
            extract_archive(&zip, Some(ARCHIVE_TAR_GZ), ArchiveLayout::none(), "sd", None).is_err()
        );
    }

    #[test]
    fn extract_tar_xz_rejects_zip_bytes() {
        let zip = synthetic_zip(&[("x", &[0u8; 4])]);
        assert!(
            extract_archive(&zip, Some(ARCHIVE_TAR_XZ), ArchiveLayout::none(), "sd", None).is_err()
        );
    }

    // ── one-pass unpack-and-pack ──────────────────────────────────────

    #[test]
    fn pack_archive_writes_every_file_entry() {
        let zip = synthetic_zip(&[("a.txt", &b"aaa"[..]), ("sub/b.txt", &b"bbb"[..])]);
        let packed = pack_archive(
            &zip,
            Some(ARCHIVE_ZIP),
            ArchiveLayout::none(),
            "test",
            None,
            None,
            &PackControl::isolated(),
        )
        .unwrap();
        assert_eq!(packed.content_bytes, 6);
        let mut archive =
            zip::ZipArchive::new(std::fs::File::open(packed.payload_path()).unwrap()).unwrap();
        assert_eq!(archive.len(), 2);

        let mut names: Vec<String> = (0..archive.len())
            .map(|i| {
                archive
                    .by_index(i)
                    .expect("zip fixture entry")
                    .name()
                    .expect("zip fixture name")
                    .to_string()
            })
            .collect();
        names.sort();
        assert_eq!(names, vec!["a.txt", "sub/b.txt"]);
    }

    /// Every regular-file member of an archive, sorted by path.
    fn archive_file_entries(bytes: &[u8], format: &str) -> Vec<(String, Vec<u8>)> {
        use std::io::Read as _;

        fn collect_tar_files<R: Read>(
            mut archive: tar::Archive<R>,
            entries: &mut Vec<(String, Vec<u8>)>,
        ) {
            use std::io::Read as _;
            for entry in archive.entries().unwrap() {
                let mut entry = entry.unwrap();
                if !entry.header().entry_type().is_file() {
                    continue;
                }
                let name = entry.path().unwrap().to_string_lossy().into_owned();
                let mut content = Vec::new();
                entry.read_to_end(&mut content).unwrap();
                entries.push((name, content));
            }
        }

        let mut entries = Vec::new();
        match format {
            ARCHIVE_ZIP => {
                let mut archive = zip::ZipArchive::new(std::io::Cursor::new(bytes)).unwrap();
                for i in 0..archive.len() {
                    let mut entry = archive.by_index(i).unwrap();
                    if entry.is_dir() {
                        continue;
                    }
                    let name = entry.name().unwrap().to_string();
                    let mut content = Vec::new();
                    entry.read_to_end(&mut content).unwrap();
                    entries.push((name, content));
                }
            }
            ARCHIVE_TAR_GZ => {
                let decoder = flate2::read::GzDecoder::new(std::io::Cursor::new(bytes));
                collect_tar_files(tar::Archive::new(decoder), &mut entries);
            }
            ARCHIVE_TAR_XZ => {
                let decoder = xz2::read::XzDecoder::new(std::io::Cursor::new(bytes));
                collect_tar_files(tar::Archive::new(decoder), &mut entries);
            }
            other => panic!("unsupported test format {other}"),
        }
        entries.sort();
        entries
    }

    /// Packs `bytes` and checks the payload holds exactly the archive's file
    /// set and per-file bytes, with the content total equal to their sum.
    fn assert_contents_equivalence(bytes: &[u8], format: &str) {
        use std::io::Read as _;

        let packed = pack_archive(
            bytes,
            Some(format),
            ArchiveLayout::none(),
            "tool",
            None,
            None,
            &PackControl::isolated(),
        )
        .expect("archive packs");
        let mut archive =
            zip::ZipArchive::new(std::fs::File::open(packed.payload_path()).unwrap()).unwrap();
        let mut payload = Vec::new();
        for i in 0..archive.len() {
            let mut entry = archive.by_index(i).unwrap();
            let name = entry.name().unwrap().to_string();
            let mut content = Vec::new();
            entry.read_to_end(&mut content).unwrap();
            payload.push((name, content));
        }
        payload.sort();

        let expected = archive_file_entries(bytes, format);
        assert_eq!(payload, expected, "{format} payload must hold the same files and bytes");
        let expected_total: u64 = expected.iter().map(|(_, body)| body.len() as u64).sum();
        assert_eq!(packed.content_bytes, expected_total, "{format} content total");
    }

    #[test]
    fn contents_equivalence_zip() {
        let zip = synthetic_zip(&[("root/bin/tool", EXEC_BYTES), ("root/README.txt", b"readme")]);
        assert_contents_equivalence(&zip, ARCHIVE_ZIP);
    }

    // ── Parallel ZIP member decode ───────────────────────────────────

    /// Payload entries in order, the executable candidate, and the content
    /// total, as returned by [`packed_zip_entries`] and [`packed_tar_entries`].
    type PackedEntries = (Vec<(String, Vec<u8>)>, Option<String>, u64);

    /// Packs `zip` with `workers` decoders and returns the payload entries in
    /// order, the executable candidate, and the content total.
    fn packed_zip_entries(zip: &[u8], workers: usize, cb: Option<&dyn Fn(u64)>) -> PackedEntries {
        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let payload_path = temp_root.path().join("payload.zip");
        let file = std::fs::File::create(&payload_path).unwrap();
        let mut sink = PayloadSink::new("tool", None, file);
        pack_zip_entries_with_workers(
            zip,
            &mut sink,
            0,
            "tool",
            cb,
            &PackControl::isolated(),
            workers,
            None,
        )
        .expect("zip packs");
        let (content_bytes, exec) = sink.finish().expect("payload finalizes");
        let mut archive =
            zip::ZipArchive::new(std::fs::File::open(&payload_path).unwrap()).unwrap();
        let mut entries = Vec::new();
        for i in 0..archive.len() {
            let mut entry = archive.by_index(i).unwrap();
            let name = entry.name().unwrap().to_string();
            let mut body = Vec::new();
            entry.read_to_end(&mut body).unwrap();
            entries.push((name, body));
        }
        (entries, exec, content_bytes)
    }

    /// The parallel path writes the same tree the sequential path does: same
    /// member order, same bytes, same executable, same total. The fixture mixes
    /// nested directories, an executable pair, an empty file, and a member
    /// large enough to span several progress chunks. The recorded progress is
    /// asserted to be non-decreasing only: this test does not force
    /// out-of-order completion.
    #[test]
    fn zip_parallel_pack_matches_sequential_contents() {
        let nested = vec![7u8; 150_000];
        let zip = synthetic_zip(&[
            ("root/bin/tool.exe", b"windows-payload"),
            ("root/bin/tool", EXEC_BYTES),
            ("root/nested/deep/data.bin", nested.as_slice()),
            ("root/README.txt", b"readme"),
            ("root/empty.txt", b""),
        ]);

        let positions: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&positions);
        let cb = move |pos: u64| recorder.lock().unwrap().push(pos);

        let (parallel, parallel_exec, parallel_bytes) = packed_zip_entries(&zip, 4, Some(&cb));
        let (sequential, sequential_exec, sequential_bytes) = packed_zip_entries(&zip, 1, None);

        assert_eq!(parallel, sequential, "member order and bytes are deterministic");
        assert_eq!(parallel_exec, sequential_exec, "executable selection is deterministic");
        assert_eq!(parallel_bytes, sequential_bytes, "content total is deterministic");
        assert_eq!(
            parallel_exec.as_deref(),
            Some("root/bin/tool"),
            "the direct executable wins over the .exe variant whatever the member order"
        );
        assert_eq!(
            parallel_bytes,
            u64::try_from(EXEC_BYTES.len() + b"windows-payload".len() + b"readme".len() + 150_000)
                .unwrap(),
            "empty members add nothing"
        );

        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(&zip)).unwrap();
        let mut compressed_total = 0u64;
        for i in 0..archive.len() {
            compressed_total += archive.by_index(i).unwrap().compressed_size();
        }
        let observed = positions.lock().unwrap();
        assert!(!observed.is_empty(), "the writer reported progress");
        assert!(
            observed.windows(2).all(|pair| pair[0] <= pair[1]),
            "out-of-order member completion must not move the position backwards: {observed:?}"
        );
        assert_eq!(*observed.last().unwrap(), compressed_total, "the final position is the total");
    }

    /// Records how many ZIP decoders ran at once and holds the first two until
    /// each other arrives, so overlap is observed rather than assumed.
    struct DecodeWitness {
        /// `(active, peak)` decoders.
        state: Mutex<(usize, usize)>,
        /// Wakes the waiting decoders when one arrives.
        changed: std::sync::Condvar,
    }

    impl DecodeWitness {
        fn new() -> Self {
            Self { state: Mutex::new((0, 0)), changed: std::sync::Condvar::new() }
        }

        /// Counts one decoder in, waits (bounded) for `expected` decoders,
        /// counts out.
        fn observe(&self, expected: usize) {
            let mut state = self.state.lock().unwrap();
            state.0 += 1;
            state.1 = state.1.max(state.0);
            self.changed.notify_all();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while state.0 < expected {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                state = self.changed.wait_timeout(state, remaining).unwrap().0;
            }
            state.0 -= 1;
        }

        fn peak(&self) -> usize {
            self.state.lock().unwrap().1
        }
    }

    /// Installs a pack-entry witness on this thread: every pack started while
    /// the guard lives counts in the witness and waits for `expected` packs to
    /// run together. Returns the witness and the guard that clears the hook.
    fn witness_pack_overlap(expected: usize) -> (Arc<DecodeWitness>, PackEntryHookGuard) {
        let witness = Arc::new(DecodeWitness::new());
        let hooked = Arc::clone(&witness);
        PACK_ENTRY_HOOK.with(|slot| {
            *slot.borrow_mut() = Some(Arc::new(move || hooked.observe(expected)));
        });
        (witness, PackEntryHookGuard)
    }

    /// Clears the thread's pack-entry hook on drop, panic included.
    struct PackEntryHookGuard;

    impl Drop for PackEntryHookGuard {
        fn drop(&mut self) {
            PACK_ENTRY_HOOK.with(|slot| *slot.borrow_mut() = None);
        }
    }

    /// Two decoders are in flight at the same time when the process-wide slot
    /// cap allows it; the witness waits for the second before the first may
    /// finish, so a sequential implementation times out and reports a peak of
    /// one. On a one-core host the cap is one and no overlap is possible.
    #[test]
    fn zip_members_decode_concurrently() {
        let payload = pseudo_random_buffer(200_000);
        let zip = synthetic_zip(&[
            ("a.bin", payload.as_slice()),
            ("b.bin", payload.as_slice()),
            ("c.bin", payload.as_slice()),
            ("d.bin", payload.as_slice()),
        ]);
        let witness = DecodeWitness::new();
        let expected = archive_worker_slots().capacity().min(2);
        let hook = |_: usize| witness.observe(expected);
        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let file = std::fs::File::create(temp_root.path().join("payload.zip")).unwrap();
        let mut sink = PayloadSink::new("tool", None, file);
        pack_zip_entries_with_workers(
            &zip,
            &mut sink,
            0,
            "tool",
            None,
            &PackControl::isolated(),
            2,
            Some(&hook),
        )
        .expect("zip packs");
        sink.finish().expect("payload finalizes");
        assert_eq!(witness.peak(), expected, "decoders overlap up to the process-wide slot cap");
    }

    /// Cancelling inside a decoder stops the run, and nothing decoded after the
    /// stop reaches the payload: the only file left is the payload itself.
    #[test]
    fn zip_cancellation_writes_no_members_after_return() {
        let payload = pseudo_random_buffer(200_000);
        let zip = synthetic_zip(&[
            ("a.bin", payload.as_slice()),
            ("b.bin", payload.as_slice()),
            ("c.bin", payload.as_slice()),
        ]);
        let pool = TaskPool::new();
        let hook = |_: usize| pool.cancel();
        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let payload_path = temp_root.path().join("payload.zip");
        let file = std::fs::File::create(&payload_path).unwrap();
        let mut sink = PayloadSink::new("tool", None, file);
        let error = pack_zip_entries_with_workers(
            &zip,
            &mut sink,
            0,
            "tool",
            None,
            &PackControl::from_pool(&pool),
            2,
            Some(&hook),
        )
        .expect_err("a cancelled run fails");
        assert!(error.to_string().contains("cancelled"), "the error names cancellation: {error}");
        let (content_bytes, _exec) = sink.finish().expect("the empty payload finalizes");
        assert_eq!(content_bytes, 0, "no member completed after cancellation");
        let entries: Vec<_> = std::fs::read_dir(temp_root.path()).unwrap().collect();
        assert_eq!(entries.len(), 1, "decoders leave no temp files behind");
    }

    /// Packs `zip` with `workers` decoders and `budget_bytes` of look-ahead,
    /// recording which member positions a decoder started on.
    fn packed_zip_entries_with_budget(
        zip: &[u8],
        workers: usize,
        budget_bytes: u64,
        hook: Option<&(dyn Fn(usize) + Sync)>,
    ) -> PackedEntries {
        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let payload_path = temp_root.path().join("payload.zip");
        let file = std::fs::File::create(&payload_path).unwrap();
        let mut sink = PayloadSink::new("tool", None, file);
        pack_zip_entries_with_limits(
            zip,
            &mut sink,
            0,
            "tool",
            None,
            &PackControl::isolated(),
            workers,
            budget_bytes,
            hook,
        )
        .expect("zip packs");
        let (content_bytes, exec) = sink.finish().expect("payload finalizes");
        let mut archive =
            zip::ZipArchive::new(std::fs::File::open(&payload_path).unwrap()).unwrap();
        let mut entries = Vec::new();
        for i in 0..archive.len() {
            let mut entry = archive.by_index(i).unwrap();
            let name = entry.name().unwrap().to_string();
            let mut body = Vec::new();
            entry.read_to_end(&mut body).unwrap();
            entries.push((name, body));
        }
        (entries, exec, content_bytes)
    }

    /// Packs `zip` expecting rejection and returns the error.
    fn pack_zip_error(
        zip: &[u8],
        workers: usize,
        budget_bytes: u64,
    ) -> crate::error::ConductorError {
        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let file = std::fs::File::create(temp_root.path().join("payload.zip")).unwrap();
        let mut sink = PayloadSink::new("tool", None, file);
        pack_zip_entries_with_limits(
            zip,
            &mut sink,
            0,
            "tool",
            None,
            &PackControl::isolated(),
            workers,
            budget_bytes,
            None,
        )
        .expect_err("the archive is rejected")
    }

    /// A member larger than the look-ahead is never buffered by a decoder: the
    /// ordered writer streams it, so a small budget still packs a big member
    /// with the right contents.
    #[test]
    fn zip_member_beyond_the_budget_streams_instead_of_buffering() {
        let big = vec![3u8; 1_000_000];
        let zip = synthetic_zip(&[
            ("small.bin", b"small"),
            ("big.bin", big.as_slice()),
            ("tail.bin", b"tail"),
        ]);
        let decoded: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&decoded);
        let hook = move |position: usize| recorder.lock().unwrap().push(position);

        let (entries, _, content) = packed_zip_entries_with_budget(&zip, 2, 1024, Some(&hook));
        let (expected, _, expected_content) = packed_zip_entries(&zip, 1, None);

        assert_eq!(entries, expected, "streamed and buffered members hold the same bytes");
        assert_eq!(content, expected_content, "content total matches the sequential pack");
        let decoded = decoded.lock().unwrap();
        assert!(decoded.contains(&0), "a member that fits the budget is decoded by a worker");
        assert!(
            !decoded.contains(&1),
            "the member past the budget is streamed by the writer, never buffered: {decoded:?}"
        );
    }

    /// Asserts `error` is the ZIP reader's declared-size rejection for
    /// `member`, surfaced through this module's read context.
    ///
    /// The `zip` crate's `Crc32Reader` is given the central directory's size as
    /// a limit and fails a read that crosses it ("File is larger than its
    /// declared uncompressed size", `io::ErrorKind::InvalidData`). That is the
    /// layer a real oversized member hits first, so the tests below assert it
    /// rather than this module's own cap message.
    fn assert_declared_size_rejection(error: &crate::error::ConductorError, member: &str) {
        match error {
            crate::error::ConductorError::Io { operation, path, source } => {
                assert_eq!(operation, "read zip entry");
                assert_eq!(path, std::path::Path::new(member));
                assert_eq!(source.kind(), std::io::ErrorKind::InvalidData);
                assert!(
                    source
                        .to_string()
                        .contains("File is larger than its declared uncompressed size"),
                    "the rejection is the ZIP reader's: {source}"
                );
            }
            other => panic!("expected the ZIP reader's read error, got {other:?}"),
        }
    }

    /// A buffered member whose body is larger than the central directory
    /// declares is an error, not an unbounded buffer. The ZIP reader enforces
    /// the declared size, so this asserts its diagnostic; the cap in this
    /// module is proved directly by `buffered_member_stops_at_its_declared_cap`.
    #[test]
    fn zip_buffered_member_past_declared_size_is_an_error() {
        let body = vec![7u8; 100_000];
        let mut zip = synthetic_zip(&[("tool", EXEC_BYTES), ("bomb.bin", body.as_slice())]);
        patch_zip_declared_size(&mut zip, "bomb.bin", 16);
        let error = pack_zip_error(&zip, 2, ZIP_LOOKAHEAD_BYTES);
        assert_declared_size_rejection(&error, "bomb.bin");
    }

    /// The streamed path reads through the same ZIP reader, so an oversized
    /// member is rejected at the reader's declared-size cap before it can be
    /// read unbounded; the writer never buffers it. The reader enforces the
    /// central directory's size, so the ordered writer's own `expands past its
    /// declared size` guard is unreachable for a real header; this module's
    /// cap is instead proved directly by
    /// `buffered_member_stops_at_its_declared_cap`, which lies about the
    /// declared size of a buffered member.
    #[test]
    fn zip_streamed_member_past_declared_size_is_an_error() {
        // Declared 2000 > the 1024 budget, so the writer streams it, while the
        // real body is 100 000 bytes.
        let body = vec![7u8; 100_000];
        let mut zip = synthetic_zip(&[("tool", EXEC_BYTES), ("bomb.bin", body.as_slice())]);
        patch_zip_declared_size(&mut zip, "bomb.bin", 2000);
        let error = pack_zip_error(&zip, 2, 1024);
        assert_declared_size_rejection(&error, "bomb.bin");
    }

    /// Two failing members report the lowest archive index even when the
    /// higher one is ready first: position 0 sleeps before decoding, so on a
    /// multi-core host `c.bin` fails first and `a.bin` must still win. With one
    /// decoder slot the sleep serializes them, and the assertion holds either
    /// way.
    #[test]
    fn zip_reports_the_lowest_failed_member() {
        let data = vec![5u8; 50_000];
        let mut zip = synthetic_zip(&[
            ("a.bin", data.as_slice()),
            ("ok.bin", b"ok"),
            ("c.bin", data.as_slice()),
        ]);
        patch_zip_declared_size(&mut zip, "a.bin", 8);
        patch_zip_declared_size(&mut zip, "c.bin", 8);
        let hook = |position: usize| {
            if position == 0 {
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        };
        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let file = std::fs::File::create(temp_root.path().join("payload.zip")).unwrap();
        let mut sink = PayloadSink::new("tool", None, file);
        let error = pack_zip_entries_with_limits(
            &zip,
            &mut sink,
            0,
            "tool",
            None,
            &PackControl::isolated(),
            3,
            ZIP_LOOKAHEAD_BYTES,
            Some(&hook),
        )
        .expect_err("both failing members reject the archive");
        assert!(error.to_string().contains("a.bin"), "the lowest failing member wins: {error}");
    }

    /// The declared-size cap itself stops a member, and the error names the
    /// member's path. The work item lies about the size, which the ZIP reader
    /// would otherwise enforce before this cap is reached.
    #[test]
    fn buffered_member_stops_at_its_declared_cap() {
        let body = vec![7u8; 100_000];
        let zip = synthetic_zip(&[("bomb.bin", body.as_slice())]);
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(zip.as_slice())).unwrap();
        let item = ZipWorkItem {
            index: 0,
            out_path: std::path::PathBuf::from("bomb.bin"),
            compressed_size: body.len() as u64,
            uncompressed_size: 16,
        };
        let mut buffer = vec![0u8; read_chunk_len()];
        let outcome = decode_zip_member(
            &mut archive,
            &item,
            &mut buffer,
            "tool",
            &PackControl::isolated(),
            &AtomicUsize::new(usize::MAX),
            0,
        );
        match outcome {
            ZipMemberOutcome::Failed(error) => {
                let message = error.to_string();
                assert!(message.contains("bomb.bin"), "names the member: {message}");
                assert!(message.contains("expands past its declared size"), "{message}");
            }
            ZipMemberOutcome::Decoded(_) | ZipMemberOutcome::Stopped => {
                panic!("the member must stop at its declared cap");
            }
        }
    }

    /// A decoder waiting on the process-wide gate gives up when the archive
    /// stops, so a stopped writer cannot leave the scope blocked on bytes that
    /// queued members hold.
    #[test]
    fn global_byte_gate_gives_up_when_stopped() {
        let gate = ZipGlobalBudget {
            capacity: 10,
            available: Mutex::new(0),
            changed: std::sync::Condvar::new(),
        };
        let stopped = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| gate.acquire(1, || stopped.load(Ordering::Acquire)));
            // The gate is full and nothing releases it: only the stop can free
            // the waiter. Without the stop check this join never returns.
            stopped.store(true, Ordering::Release);
            gate.wake_all();
            assert_eq!(waiter.join().unwrap(), None);
        });
    }

    /// Cancelling from the writer's progress callback, after bytes were already
    /// written, stops the run instead of only cancelling before it starts.
    #[test]
    fn zip_mid_run_cancellation_stops_after_writing() {
        let payload = pseudo_random_buffer(100_000);
        let zip = synthetic_zip(&[
            ("a.bin", payload.as_slice()),
            ("b.bin", payload.as_slice()),
            ("c.bin", payload.as_slice()),
        ]);
        let pool = TaskPool::new();
        let cancelled = AtomicBool::new(false);
        let cb = |position: u64| {
            if position > 0 && !cancelled.swap(true, Ordering::AcqRel) {
                pool.cancel();
            }
        };
        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let file = std::fs::File::create(temp_root.path().join("payload.zip")).unwrap();
        let mut sink = PayloadSink::new("tool", None, file);
        let error = pack_zip_entries_with_workers(
            &zip,
            &mut sink,
            0,
            "tool",
            Some(&cb),
            &PackControl::from_pool(&pool),
            2,
            None,
        )
        .expect_err("the cancelled run fails");
        assert!(error.to_string().contains("cancelled"), "the error names cancellation: {error}");
        assert!(cancelled.load(Ordering::Acquire), "progress was reported before the stop");
    }

    /// A panicking decoder is reported as a member failure instead of leaving
    /// the scope waiting forever on a leaked reservation.
    #[test]
    fn zip_panicking_decoder_does_not_hang() {
        let zip = synthetic_zip(&[("a.bin", b"a"), ("b.bin", b"b")]);
        let hook = |position: usize| {
            assert!(position != 0, "injected decoder panic");
        };
        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let file = std::fs::File::create(temp_root.path().join("payload.zip")).unwrap();
        let mut sink = PayloadSink::new("tool", None, file);
        let error = pack_zip_entries_with_workers(
            &zip,
            &mut sink,
            0,
            "tool",
            None,
            &PackControl::isolated(),
            2,
            Some(&hook),
        )
        .expect_err("the panicking member fails");
        assert!(
            error.to_string().contains("panicked at member 0"),
            "the panic is reported as a member failure: {error}"
        );
    }

    /// A panicking progress callback unwinds out of the writer without leaving
    /// decoders blocked on the budget.
    ///
    /// The look-ahead admits exactly one of the two members, so the second
    /// decoder is queued on the byte budget while the writer reports progress
    /// for the first. The decode hook delays the first member long enough for
    /// that queue to form; the progress callback snapshots the decoded set at
    /// the panic, when the first member's reservation is still held, so only
    /// the first can appear. Without the writer's stop guard, the panic would
    /// leave the queued decoder waiting for bytes the writer never releases.
    ///
    /// A hang here is bounded by the test runner's per-test timeout. An
    /// in-test watchdog thread cannot own the pack: [`PayloadSink`] holds a
    /// `&dyn Fn(u64)` for its compress callback, and that trait object is not
    /// `Sync`, so it is not `Send` across a thread spawn.
    #[test]
    fn zip_panicking_progress_callback_does_not_hang() {
        let first = vec![1u8; 100_000];
        let second = vec![2u8; 100_000];
        let zip = synthetic_zip(&[("a.bin", first.as_slice()), ("b.bin", second.as_slice())]);
        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let file = std::fs::File::create(temp_root.path().join("payload.zip")).unwrap();
        let mut sink = PayloadSink::new("tool", None, file);
        let decoded: std::sync::Arc<std::sync::Mutex<Vec<usize>>> = std::sync::Arc::default();
        let seen_at_panic = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let snapshot = std::sync::Arc::clone(&seen_at_panic);
        let decoded_in_cb = std::sync::Arc::clone(&decoded);
        let cb = move |_: u64| {
            *snapshot.lock().unwrap() = decoded_in_cb.lock().unwrap().clone();
            panic!("injected progress panic");
        };
        let recorder = std::sync::Arc::clone(&decoded);
        let hook = move |position: usize| {
            recorder.lock().unwrap().push(position);
            if position == 0 {
                // The second decoder can only reserve after the first releases,
                // so it queues during this window; the panic then has to stop it.
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            pack_zip_entries_with_limits(
                &zip,
                &mut sink,
                0,
                "tool",
                Some(&cb),
                &PackControl::isolated(),
                2,
                first.len() as u64,
                Some(&hook),
            )
        }));
        assert!(result.is_err(), "the panic propagates rather than hanging");
        assert_eq!(
            *seen_at_panic.lock().unwrap(),
            vec![0],
            "the saturated budget kept the second member queued at the panic"
        );
    }

    // ── Pipelined tar member preparation ─────────────────────────────

    /// Packs `tgz` with `workers` preparation workers and `budget_bytes` of
    /// look-ahead, returning the payload entries in order, the executable
    /// candidate, and the content total.
    fn packed_tar_entries(
        tgz: &[u8],
        workers: usize,
        budget_bytes: u64,
        hook: Option<&(dyn Fn(usize) + Sync)>,
    ) -> PackedEntries {
        use std::io::Read as _;

        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let payload_path = temp_root.path().join("payload.zip");
        let file = std::fs::File::create(&payload_path).unwrap();
        let mut sink = PayloadSink::new("tool", None, file);
        pack_tar_gz_with_limits(
            tgz,
            &mut sink,
            0,
            "tool",
            None,
            &PackControl::isolated(),
            workers,
            budget_bytes,
            hook,
        )
        .expect("tar packs");
        let (content_bytes, exec) = sink.finish().expect("payload finalizes");
        let mut archive =
            zip::ZipArchive::new(std::fs::File::open(&payload_path).unwrap()).unwrap();
        let mut entries = Vec::new();
        for i in 0..archive.len() {
            let mut entry = archive.by_index(i).unwrap();
            let name = entry.name().unwrap().to_string();
            let mut body = Vec::new();
            entry.read_to_end(&mut body).unwrap();
            entries.push((name, body));
        }
        (entries, exec, content_bytes)
    }

    /// The pipelined path writes the same tree the sequential one does: same
    /// member order, same bytes, same executable, same total. The fixture
    /// mixes nested directories, an executable pair, an empty file, and a
    /// member spanning several progress chunks.
    #[test]
    fn tar_parallel_prepare_matches_sequential_contents() {
        let nested = vec![7u8; 150_000];
        let tgz = synthetic_tar_gz(&[
            ("root/bin/tool.exe", b"windows-payload"),
            ("root/bin/tool", EXEC_BYTES),
            ("root/nested/deep/data.bin", nested.as_slice()),
            ("root/README.txt", b"readme"),
            ("root/empty.txt", b""),
        ]);

        let (parallel, parallel_exec, parallel_bytes) =
            packed_tar_entries(&tgz, 4, TAR_LOOKAHEAD_BYTES, None);
        let (sequential, sequential_exec, sequential_bytes) =
            packed_tar_entries(&tgz, 1, TAR_LOOKAHEAD_BYTES, None);

        assert_eq!(parallel, sequential, "member order and bytes are deterministic");
        assert_eq!(parallel_exec, sequential_exec, "executable selection is deterministic");
        assert_eq!(parallel_bytes, sequential_bytes, "content total is deterministic");
        assert_eq!(
            parallel_exec.as_deref(),
            Some("root/bin/tool"),
            "the direct executable wins over the .exe variant whatever the member order"
        );
    }

    /// Two preparation workers run at the same time: the witness holds the
    /// first two until each other arrives, so a sequential implementation times
    /// out and reports a peak of one.
    #[test]
    fn tar_members_prepare_concurrently() {
        let payload = pseudo_random_buffer(200_000);
        let tgz = synthetic_tar_gz(&[
            ("a.bin", payload.as_slice()),
            ("b.bin", payload.as_slice()),
            ("c.bin", payload.as_slice()),
        ]);
        let witness = DecodeWitness::new();
        let expected = archive_worker_slots().capacity().min(2);
        let hook = |_: usize| witness.observe(expected);

        let (_, _, content) = packed_tar_entries(&tgz, 2, TAR_LOOKAHEAD_BYTES, Some(&hook));

        assert_eq!(witness.peak(), expected, "preparation workers overlap up to the gate cap");
        assert_eq!(content, 3 * payload.len() as u64, "every member is written");
    }

    /// Cancelling inside a preparation worker stops the run, and nothing
    /// prepared after the stop reaches the payload: the only file left is the
    /// payload itself.
    #[test]
    fn tar_cancellation_writes_no_members_after_return() {
        let payload = pseudo_random_buffer(200_000);
        let tgz = synthetic_tar_gz(&[
            ("a.bin", payload.as_slice()),
            ("b.bin", payload.as_slice()),
            ("c.bin", payload.as_slice()),
        ]);
        let pool = TaskPool::new();
        let hook = |_: usize| pool.cancel();
        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let payload_path = temp_root.path().join("payload.zip");
        let file = std::fs::File::create(&payload_path).unwrap();
        let mut sink = PayloadSink::new("tool", None, file);
        let error = pack_tar_gz_with_limits(
            &tgz,
            &mut sink,
            0,
            "tool",
            None,
            &PackControl::from_pool(&pool),
            2,
            TAR_LOOKAHEAD_BYTES,
            Some(&hook),
        )
        .expect_err("a cancelled run fails");
        assert!(error.to_string().contains("cancelled"), "the error names cancellation: {error}");
        let (content_bytes, _exec) = sink.finish().expect("the empty payload finalizes");
        assert_eq!(content_bytes, 0, "no member completed after cancellation");
        let entries: Vec<_> = std::fs::read_dir(temp_root.path()).unwrap().collect();
        assert_eq!(entries.len(), 1, "workers leave no temp files behind");
    }

    /// A panicking preparation hook is reported as a member failure instead of
    /// leaving the ordered writer waiting on a worker that never reports.
    #[test]
    fn tar_panicking_prepare_hook_does_not_hang() {
        let tgz = synthetic_tar_gz(&[("a.bin", b"a"), ("b.bin", b"b")]);
        let hook = |position: usize| {
            assert!(position != 0, "injected preparation panic");
        };
        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let file = std::fs::File::create(temp_root.path().join("payload.zip")).unwrap();
        let mut sink = PayloadSink::new("tool", None, file);
        let error = pack_tar_gz_with_limits(
            &tgz,
            &mut sink,
            0,
            "tool",
            None,
            &PackControl::isolated(),
            2,
            TAR_LOOKAHEAD_BYTES,
            Some(&hook),
        )
        .expect_err("the panicking member fails");
        assert!(
            error.to_string().contains("panicked at member 0"),
            "the panic is reported as a member failure: {error}"
        );
    }

    /// A preparation panic while the decoder is blocked on the look-ahead must
    /// still end the run. The drain after a failure waits for the channel to
    /// disconnect, and a worker parked on an empty queue keeps its sender
    /// alive until the queue closes; with a one-byte look-ahead the second
    /// member's reservation blocks, so the failure is consumed from inside
    /// `reserve`.
    #[test]
    fn tar_panicking_prepare_hook_while_reserve_blocked_does_not_hang() {
        let tgz = synthetic_tar_gz(&[("a.bin", b"a"), ("b.bin", b"b"), ("c.bin", b"c")]);
        let hook = |position: usize| {
            assert!(position != 0, "injected preparation panic");
        };
        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let file = std::fs::File::create(temp_root.path().join("payload.zip")).unwrap();
        let mut sink = PayloadSink::new("tool", None, file);
        let error = pack_tar_gz_with_limits(
            &tgz,
            &mut sink,
            0,
            "tool",
            None,
            &PackControl::isolated(),
            2,
            1,
            Some(&hook),
        )
        .expect_err("the panicking member fails");
        assert!(
            error.to_string().contains("panicked at member 0"),
            "the panic is reported as a member failure: {error}"
        );
    }

    /// A member larger than the look-ahead is never buffered: the writer
    /// streams it at its turn, so a small budget still packs a big member with
    /// the right contents.
    #[test]
    fn tar_member_beyond_the_budget_streams_instead_of_buffering() {
        let big = vec![3u8; 1_000_000];
        let tgz = synthetic_tar_gz(&[
            ("small.bin", b"small"),
            ("big.bin", big.as_slice()),
            ("tail.bin", b"tail"),
        ]);
        let prepared: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&prepared);
        let hook = move |position: usize| recorder.lock().unwrap().push(position);

        let (entries, _, content) = packed_tar_entries(&tgz, 2, 1024, Some(&hook));
        let (expected, _, expected_content) =
            packed_tar_entries(&tgz, 2, TAR_LOOKAHEAD_BYTES, None);

        assert_eq!(entries, expected, "streamed and buffered members hold the same bytes");
        assert_eq!(content, expected_content, "content total matches the buffered pack");
        let prepared = prepared.lock().unwrap();
        assert!(prepared.contains(&0), "a member that fits the budget is prepared by a worker");
        assert!(
            !prepared.contains(&1),
            "the member past the budget is streamed by the writer, never buffered: {prepared:?}"
        );
    }

    /// A CAS that counts writes, so a cancelled source can be shown to store
    /// nothing rather than merely returning an error.
    #[derive(Default)]
    struct CountingCas {
        inner: InMemoryCas,
        puts: AtomicUsize,
    }

    impl CountingCas {
        fn puts(&self) -> usize {
            self.puts.load(Ordering::Acquire)
        }
    }

    #[async_trait::async_trait]
    impl CasApi for CountingCas {
        async fn put(&self, data: bytes::Bytes) -> Result<Hash, mediapm_cas::CasError> {
            self.puts.fetch_add(1, Ordering::AcqRel);
            self.inner.put(data).await
        }

        async fn stat(&self, hash: Hash) -> Result<mediapm_cas::ObjectMeta, mediapm_cas::CasError> {
            self.inner.stat(hash).await
        }

        async fn delete(&self, hash: Hash) -> Result<(), mediapm_cas::CasError> {
            self.inner.delete(hash).await
        }

        async fn get_to_writer<W: tokio::io::AsyncWrite + Send + Unpin>(
            &self,
            hash: Hash,
            writer: W,
        ) -> Result<(), mediapm_cas::CasError> {
            self.inner.get_to_writer(hash, writer).await
        }
    }

    /// A cancelled source returns before its payload reaches CAS.
    #[tokio::test]
    async fn cancelled_source_writes_no_cas_objects() {
        let data = vec![9u8; 100_000];
        let zip = synthetic_zip(&[("tool", EXEC_BYTES), ("data.bin", data.as_slice())]);
        let pool = TaskPool::new();
        pool.cancel();
        let cas = CountingCas::default();
        let mut budget = MultiItemBudget::new();
        budget.add_item(zip.len() as u64);
        budget.add_item(0);
        let error = process_single_source(
            bytes::Bytes::copy_from_slice(&zip),
            Some(ARCHIVE_ZIP),
            "linux",
            "tool",
            "",
            ArchiveLayout::none(),
            &cas,
            &budget,
            0,
            2,
            &pool,
            None,
            &Arc::new(Mutex::new(0)),
            2,
            &Arc::new(AtomicU64::new(1)),
            &{
                let mut cas_budget = MultiItemBudget::new();
                cas_budget.add_item(u64::MAX);
                cas_budget
            },
            0,
            &Mutex::new(0),
            &AtomicU64::new(1),
            1,
        )
        .await
        .expect_err("a cancelled source fails");
        assert!(error.to_string().contains("cancelled"), "the error names cancellation: {error}");
        assert_eq!(cas.puts(), 0, "no CAS object was written after cancellation");
    }

    /// A CAS whose payload import blocks until the test releases it, so the
    /// progress state during finalization can be observed from outside.
    struct BlockingCas {
        inner: InMemoryCas,
        entered: tokio::sync::Semaphore,
        release: tokio::sync::Semaphore,
    }

    impl BlockingCas {
        fn new() -> Self {
            Self {
                inner: InMemoryCas::default(),
                entered: tokio::sync::Semaphore::new(0),
                release: tokio::sync::Semaphore::new(0),
            }
        }
    }

    #[async_trait::async_trait]
    impl CasApi for BlockingCas {
        async fn put(&self, data: bytes::Bytes) -> Result<Hash, mediapm_cas::CasError> {
            self.inner.put(data).await
        }

        async fn put_stream<R: tokio::io::AsyncRead + Send + Unpin>(
            &self,
            mut reader: R,
        ) -> Result<Hash, mediapm_cas::CasError> {
            use tokio::io::AsyncReadExt;
            let mut buf = Vec::new();
            reader.read_to_end(&mut buf).await?;
            // Announce the import, then block: the item tally must still be
            // short of its total here, and the phase already Finalizing.
            self.entered.add_permits(1);
            self.release.acquire().await.expect("release semaphore").forget();
            self.inner.put(bytes::Bytes::from(buf)).await
        }

        async fn stat(&self, hash: Hash) -> Result<mediapm_cas::ObjectMeta, mediapm_cas::CasError> {
            self.inner.stat(hash).await
        }

        async fn delete(&self, hash: Hash) -> Result<(), mediapm_cas::CasError> {
            self.inner.delete(hash).await
        }

        async fn get_to_writer<W: tokio::io::AsyncWrite + Send + Unpin>(
            &self,
            hash: Hash,
            writer: W,
        ) -> Result<(), mediapm_cas::CasError> {
            self.inner.get_to_writer(hash, writer).await
        }
    }

    /// A CAS that counts its `put` calls and parks on the Nth one until the
    /// test releases it, so the item tally around a binary import or the
    /// payload README can be observed from outside.
    struct BlockingPutCas {
        inner: InMemoryCas,
        /// Zero-based `put` call index that parks.
        blocked_call: usize,
        /// `put` calls started so far.
        calls: AtomicUsize,
        /// `put` calls that have returned, shared with the snapshots a test
        /// records so each snapshot carries the count at delivery.
        completed: Arc<AtomicUsize>,
        entered: tokio::sync::Semaphore,
        release: tokio::sync::Semaphore,
    }

    impl BlockingPutCas {
        fn new(blocked_call: usize) -> Self {
            Self {
                inner: InMemoryCas::default(),
                blocked_call,
                calls: AtomicUsize::new(0),
                completed: Arc::new(AtomicUsize::new(0)),
                entered: tokio::sync::Semaphore::new(0),
                release: tokio::sync::Semaphore::new(0),
            }
        }

        fn completed(&self) -> Arc<AtomicUsize> {
            Arc::clone(&self.completed)
        }
    }

    #[async_trait::async_trait]
    impl CasApi for BlockingPutCas {
        async fn put(&self, data: bytes::Bytes) -> Result<Hash, mediapm_cas::CasError> {
            let call = self.calls.fetch_add(1, Ordering::AcqRel);
            if call == self.blocked_call {
                // Announce the import, then block: whatever the caller counts
                // after this returns must not be visible yet.
                self.entered.add_permits(1);
                self.release.acquire().await.expect("release semaphore").forget();
            }
            let hash = self.inner.put(data).await;
            self.completed.fetch_add(1, Ordering::AcqRel);
            hash
        }

        async fn put_stream<R: tokio::io::AsyncRead + Send + Unpin>(
            &self,
            mut reader: R,
        ) -> Result<Hash, mediapm_cas::CasError> {
            use tokio::io::AsyncReadExt;
            let mut buf = Vec::new();
            reader.read_to_end(&mut buf).await?;
            self.inner.put(bytes::Bytes::from(buf)).await
        }

        async fn stat(&self, hash: Hash) -> Result<mediapm_cas::ObjectMeta, mediapm_cas::CasError> {
            self.inner.stat(hash).await
        }

        async fn delete(&self, hash: Hash) -> Result<(), mediapm_cas::CasError> {
            self.inner.delete(hash).await
        }

        async fn get_to_writer<W: tokio::io::AsyncWrite + Send + Unpin>(
            &self,
            hash: Hash,
            writer: W,
        ) -> Result<(), mediapm_cas::CasError> {
            self.inner.get_to_writer(hash, writer).await
        }
    }

    /// One downloaded binary source, the simplest fixture whose CAS imports
    /// are the plain `put` path (the archive path imports through `put_stream`).
    fn binary_downloaded_sources() -> DownloadedSources {
        DownloadedSources {
            tool_id: "tool".to_string(),
            entries: vec![DownloadedSource {
                os: "linux".to_string(),
                arch: host_arch_label(),
                producer: SourceProducer::Fetch {
                    urls: vec!["https://example.com/tool".to_string()],
                },
                bytes: bytes::Bytes::from_static(b"binary payload"),
                expected_size: Some(14),
                actual_url: None,
                layout: ArchiveLayout::none(),
            }],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        }
    }

    /// Prints phase timings for the process/CAS split on two source shapes.
    ///
    /// Ignored because it measures rather than asserts. Run with
    /// `RUSTC_WRAPPER= cargo test -p mediapm-conductor --lib probe_process_phase_timings -- --ignored --nocapture`.
    /// The callback stamps bound pack/hash end (last Process snapshot at
    /// `items == total`), CAS begin, CAS landing, and the provider return,
    /// which includes the payload README put and the result merge. The callback
    /// count is the per-chunk overhead. Lock waits are not separable from
    /// these stamps: the shared counters are held for one snapshot each.
    #[tokio::test]
    #[ignore = "measurement probe; run explicitly with --ignored --nocapture"]
    async fn probe_process_phase_timings() {
        let binary = pseudo_random_buffer(64 * 1024 * 1024);
        let archive = synthetic_zip(&[("tool.bin", &pseudo_random_buffer(16 * 1024 * 1024))]);
        let cases: [(&str, Vec<u8>, &str); 2] = [
            ("binary-64MiB", binary, "https://example.com/tool"),
            ("zip-16MiB", archive, "https://example.com/tool.zip"),
        ];
        for (_name, payload, url) in cases {
            let size = payload.len() as u64;
            let downloaded = DownloadedSources {
                tool_id: "tool".to_string(),
                entries: vec![DownloadedSource {
                    os: "linux".to_string(),
                    arch: host_arch_label(),
                    producer: SourceProducer::Fetch { urls: vec![url.to_string()] },
                    bytes: payload.into(),
                    expected_size: Some(size),
                    actual_url: None,
                    layout: ArchiveLayout::none(),
                }],
                cached_count: 0,
                notices: Vec::new(),
                warnings: Vec::new(),
            };
            let cas = InMemoryCas::default();
            let start = std::time::Instant::now();
            let events: Arc<std::sync::Mutex<Vec<(u128, ProviderProgressSnapshot)>>> =
                Arc::new(std::sync::Mutex::new(Vec::new()));
            let sink = Arc::clone(&events);
            let cb: ProviderProgressCallback = Arc::new(move |snap| {
                sink.lock().unwrap().push((start.elapsed().as_millis(), snap));
            });
            let pool = TaskPool::new();
            process_tool_sources(&downloaded, &cas, Some(cb), &pool).await.unwrap();
            let _returned = start.elapsed().as_millis();
            let _all = events.lock().unwrap();
        }
    }

    /// Payload size of the CAS throughput probe.
    const CAS_PROBE_SIZE: usize = 128 * 1024 * 1024;
    /// Chunk size the probe reads and writes with.
    const CAS_PROBE_CHUNK: usize = 256 * 1024;

    /// Records one probe stage timing (output removed; retained as a no-op call site).
    fn report_cas_probe(_name: &str, _elapsed: std::time::Duration) {}

    /// Reads `path` once in probe chunks, optionally hashing as the CAS import does.
    async fn read_probe_payload(path: &std::path::Path, sha: bool, b3: bool) {
        use sha2::Digest;
        use tokio::io::AsyncReadExt;

        let mut file = tokio::fs::File::open(path).await.unwrap();
        let mut buf = vec![0u8; CAS_PROBE_CHUNK];
        let mut sha256 = sha.then(sha2::Sha256::new);
        let mut blake3 = b3.then(blake3::Hasher::new);
        loop {
            let n = file.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            if let Some(hasher) = sha256.as_mut() {
                hasher.update(&buf[..n]);
            }
            if let Some(hasher) = blake3.as_mut() {
                hasher.update(&buf[..n]);
            }
        }
        std::hint::black_box((sha256.map(sha2::Digest::finalize), blake3.map(|h| h.finalize())));
    }

    /// Prints where the CAS import time of a large payload goes.
    ///
    /// Ignored because it measures rather than asserts. Run with
    /// `RUSTC_WRAPPER= cargo test -p mediapm-conductor --lib --release probe_cas_import_throughput -- --ignored --nocapture`.
    /// Each case runs over 128 MiB: the same file read, the same read with the
    /// hashing the import performs, a plain copy with `sync_all`, then the real
    /// `FileSystemCas` import from memory and from a file with and without the
    /// progress callback. Running it in the unoptimized profile measures what
    /// an unoptimized build does, which is a different number entirely.
    #[tokio::test]
    #[ignore = "measurement probe; run explicitly with --ignored --nocapture"]
    async fn probe_cas_import_throughput() {
        let base = pseudo_random_buffer(CAS_PROBE_SIZE);
        let dir = mediapm_utils::temp::output_dir().expect("temp root");
        let payload_path = dir.path().join("payload.bin");
        std::fs::write(&payload_path, &base).unwrap();
        let cas = mediapm_cas::FileSystemCas::open(&dir.path().join("cas")).await.unwrap();

        let start = std::time::Instant::now();
        read_probe_payload(&payload_path, false, false).await;
        report_cas_probe("read only", start.elapsed());

        let start = std::time::Instant::now();
        read_probe_payload(&payload_path, true, false).await;
        report_cas_probe("read + sha256", start.elapsed());

        let start = std::time::Instant::now();
        read_probe_payload(&payload_path, true, true).await;
        report_cas_probe("read + sha256 + blake3", start.elapsed());

        let start = std::time::Instant::now();
        {
            let mut file = std::fs::File::create(dir.path().join("plain-copy.bin")).unwrap();
            let mut source = std::io::BufReader::with_capacity(
                CAS_PROBE_CHUNK,
                std::fs::File::open(&payload_path).unwrap(),
            );
            std::io::copy(&mut source, &mut file).unwrap();
            file.sync_all().unwrap();
        }
        report_cas_probe("plain copy + sync_all", start.elapsed());

        let start = std::time::Instant::now();
        let hash = cas.put_stream(&base[..]).await.unwrap();
        report_cas_probe("cas.put_stream (memory reader)", start.elapsed());
        std::hint::black_box(hash);

        // Each CAS case imports distinct bytes (one byte flipped), so none of
        // them takes the already-materialized skip.
        for (name, callback) in [
            ("cas.put_stream (file + sha256)", None),
            ("cas.put_stream (+ no-op cb)", Some(false)),
            ("cas.put_stream (+ bar-like cb)", Some(true)),
        ] {
            let mut payload = base.clone();
            payload[0] = payload[0].wrapping_add(1);
            std::fs::write(&payload_path, &payload).unwrap();
            let file = tokio::fs::File::open(&payload_path).await.unwrap();
            let start = std::time::Instant::now();
            let hash = match callback {
                None => cas.put_stream(Sha256Tee::new(file)).await.unwrap(),
                Some(bar_like) => {
                    let sink = std::sync::Arc::new(std::sync::Mutex::new(0u64));
                    let on_bytes = move |read: u64| {
                        let mut done = sink.lock().unwrap();
                        *done += read;
                        if bar_like {
                            let prefix = format!(
                                "{}{}{}{}{}",
                                "tool", "1.2.3", "cas", *done, CAS_PROBE_SIZE
                            );
                            std::hint::black_box(&prefix);
                        }
                    };
                    let mut reader =
                        CasProgressReader { inner: Sha256Tee::new(file), on_bytes: &on_bytes };
                    cas.put_stream(&mut reader).await.unwrap()
                }
            };
            report_cas_probe(name, start.elapsed());
            std::hint::black_box(hash);
        }
    }

    /// The process phase is complete while its CAS import blocks.
    ///
    /// Packing is the process phase's measured work, so its items reach the
    /// total (and the phase reads Finalizing) before the import is announced.
    /// The blocked import is the CAS phase's own window: it stays Active with
    /// no landed item, and the process tally never moves again.
    #[tokio::test]
    async fn process_is_complete_while_a_cas_import_blocks() {
        let zip = synthetic_zip(&[("tool", EXEC_BYTES)]);
        let cas = BlockingCas::new();
        let downloaded = DownloadedSources {
            tool_id: "tool".to_string(),
            entries: vec![DownloadedSource {
                os: "linux".to_string(),
                arch: host_arch_label(),
                producer: SourceProducer::Fetch {
                    urls: vec!["https://example.com/tool.zip".to_string()],
                },
                bytes: zip.clone().into(),
                expected_size: Some(zip.len() as u64),
                actual_url: None,
                layout: ArchiveLayout::none(),
            }],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        };
        let snapshots: Arc<std::sync::Mutex<Vec<ProviderProgressSnapshot>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let snap_clone = Arc::clone(&snapshots);
        let cb: ProviderProgressCallback = Arc::new(move |snap| {
            snap_clone.lock().unwrap().push(snap);
        });

        let pool = TaskPool::new();
        let mut process = Box::pin(process_tool_sources(&downloaded, &cas, Some(cb), &pool));
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            tokio::select! {
                result = &mut process => {
                    panic!("process finished before the CAS import was released: {result:?}")
                }
                _ = cas.entered.acquire() => {}
            }
        })
        .await
        .expect("the CAS import parks");
        {
            let all = snapshots.lock().unwrap();
            let last_process = all
                .iter()
                .rposition(|snap| snap.phase == ProviderPhase::Process)
                .expect("the process phase reported");
            let first_cas = all
                .iter()
                .position(|snap| snap.phase == ProviderPhase::Cas)
                .expect("the CAS phase was announced");
            assert_eq!(
                all[last_process].state,
                ProviderProgressState::Finalizing,
                "the process phase ends before the CAS import: {all:?}"
            );
            assert_eq!(
                all[last_process].items,
                (2, 2),
                "both process items are counted when packing ends: {all:?}"
            );
            assert!(
                last_process < first_cas,
                "the process phase completes before the CAS import is announced: {all:?}"
            );
            let last = all.last().expect("the blocked import reports");
            assert_eq!(last.phase, ProviderPhase::Cas, "the CAS phase owns the parked import");
            assert_eq!(
                last.state,
                ProviderProgressState::Active,
                "the blocked import is still active: {last:?}"
            );
            assert_eq!(last.items, (0, 1), "no CAS item landed while the import is parked");
        }
        cas.release.add_permits(1);
        process.await.expect("process succeeds once the CAS import lands");

        let all = snapshots.lock().unwrap();
        let last = all.last().expect("a final snapshot is emitted");
        assert_eq!(
            last.state,
            ProviderProgressState::Finalizing,
            "the last snapshot is finalizing"
        );
        assert_eq!(last.items, (2, 2), "the process tally stays complete through the tail");
    }

    /// A binary source's process item is counted when its hash ends, before
    /// its CAS `put` lands.
    ///
    /// Hashing is the process phase's measured work, so the process tally is
    /// complete while the import is still parked; the CAS phase owns the
    /// import and stays Active with no landed item until the put returns.
    #[tokio::test]
    async fn binary_process_item_is_counted_before_its_cas_put_lands() {
        let cas = BlockingPutCas::new(0);
        let downloaded = binary_downloaded_sources();
        let snapshots: Arc<std::sync::Mutex<Vec<ProviderProgressSnapshot>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let snap_clone = Arc::clone(&snapshots);
        let cb: ProviderProgressCallback = Arc::new(move |snap| {
            snap_clone.lock().unwrap().push(snap);
        });

        let pool = TaskPool::new();
        let mut process = Box::pin(process_tool_sources(&downloaded, &cas, Some(cb), &pool));
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            tokio::select! {
                result = &mut process => {
                    panic!("process finished before the CAS put was released: {result:?}")
                }
                _ = cas.entered.acquire() => {}
            }
        })
        .await
        .expect("the CAS put parks");
        {
            let all = snapshots.lock().unwrap();
            let last_process = all
                .iter()
                .rposition(|snap| snap.phase == ProviderPhase::Process)
                .expect("the process phase reported");
            assert_eq!(
                all[last_process].state,
                ProviderProgressState::Finalizing,
                "the process phase ends before the import lands: {all:?}"
            );
            assert_eq!(
                all[last_process].items,
                (1, 1),
                "the binary process item is counted once its hash ends: {all:?}"
            );
            let last = all.last().expect("a snapshot precedes the blocked import");
            assert_eq!(last.phase, ProviderPhase::Cas, "the CAS phase owns the parked import");
            assert_eq!(
                last.state,
                ProviderProgressState::Active,
                "the blocked import is still active: {last:?}"
            );
            assert_eq!(
                last.items,
                (0, 1),
                "the CAS item is not counted before its bytes land: {last:?}"
            );
        }
        assert_eq!(
            cas.completed().load(Ordering::Acquire),
            0,
            "the payload is not in CAS while the put is parked"
        );
        cas.release.add_permits(1);
        tokio::time::timeout(std::time::Duration::from_secs(60), process)
            .await
            .expect("process returns once released")
            .expect("process succeeds once the import lands");
        let all = snapshots.lock().unwrap();
        let last = all.last().expect("a final snapshot is emitted");
        assert_eq!(
            last.state,
            ProviderProgressState::Finalizing,
            "the last snapshot is finalizing"
        );
        assert_eq!(last.items, (1, 1), "the process tally is complete at the end");
        let last_cas = all
            .iter()
            .rev()
            .find(|snap| snap.phase == ProviderPhase::Cas)
            .expect("the CAS phase reported");
        assert_eq!(last_cas.state, ProviderProgressState::Finalizing);
        assert_eq!(last_cas.items, (1, 1), "the CAS item is counted once its bytes are in CAS");
    }

    /// The payload README is in CAS before the final Finalizing snapshot.
    ///
    /// Each recorded snapshot carries the number of CAS `put` calls that had
    /// returned when it was delivered. The README is the second put, so a
    /// snapshot claiming both while the README's own put is parked would mean
    /// the final snapshot ran first.
    #[tokio::test]
    async fn payload_readme_lands_before_the_final_finalizing_snapshot() {
        let cas = BlockingPutCas::new(1);
        let downloaded = binary_downloaded_sources();
        let completed = cas.completed();
        let snapshots: Arc<std::sync::Mutex<Vec<(ProviderProgressSnapshot, usize)>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let snap_clone = Arc::clone(&snapshots);
        let cb: ProviderProgressCallback = Arc::new(move |snap| {
            let puts = completed.load(Ordering::Acquire);
            snap_clone.lock().unwrap().push((snap, puts));
        });

        let pool = TaskPool::new();
        let mut process = Box::pin(process_tool_sources(&downloaded, &cas, Some(cb), &pool));
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            tokio::select! {
                result = &mut process => {
                    panic!("process finished before the README put was released: {result:?}")
                }
                _ = cas.entered.acquire() => {}
            }
        })
        .await
        .expect("the README put parks");
        {
            let all = snapshots.lock().unwrap();
            let (last, puts) = all.last().expect("a snapshot precedes the blocked README put");
            assert_eq!(*puts, 1, "the README is not in CAS while its put is parked: {last:?}");
            assert_eq!(last.state, ProviderProgressState::Finalizing, "{last:?}");
            assert_eq!(last.items, (1, 1), "the binary item is already counted: {last:?}");
            assert!(
                !all.iter().any(|(_, puts)| *puts == 2),
                "no snapshot follows the README put yet: {all:?}"
            );
        }
        cas.release.add_permits(1);
        tokio::time::timeout(std::time::Duration::from_secs(60), process)
            .await
            .expect("process returns once released")
            .expect("process succeeds once the README lands");
        let all = snapshots.lock().unwrap();
        let (last, puts) = all.last().expect("a final snapshot is emitted");
        assert_eq!(*puts, 2, "the final snapshot is emitted only after the README put returned");
        assert_eq!(
            last.state,
            ProviderProgressState::Finalizing,
            "the last snapshot is finalizing"
        );
        assert_eq!(last.items, (1, 1), "the final counts are unchanged by the README put");
    }

    #[test]
    fn contents_equivalence_tar_gz() {
        let tgz =
            synthetic_tar_gz(&[("root/bin/tool", EXEC_BYTES), ("root/README.txt", b"readme")]);
        assert_contents_equivalence(&tgz, ARCHIVE_TAR_GZ);
    }

    #[test]
    fn contents_equivalence_tar_xz() {
        let txz =
            synthetic_tar_xz(&[("root/bin/tool", EXEC_BYTES), ("root/README.txt", b"readme")]);
        assert_contents_equivalence(&txz, ARCHIVE_TAR_XZ);
    }

    #[test]
    fn corrupt_archive_reports_the_format_error_and_leaves_no_payload_file() {
        let txz = synthetic_tar_xz(&[("x", &[0u8; 4])]);
        let temp_root = mediapm_utils::temp::output_dir().expect("payload temp root");
        let root = temp_root.path().to_path_buf();
        let error = pack_archive_into(
            &txz,
            Some(ARCHIVE_ZIP),
            ArchiveLayout::none(),
            "tool",
            None,
            None,
            temp_root.path(),
            &PackControl::isolated(),
        )
        .expect_err("tar bytes are not a ZIP");
        assert!(
            error.to_string().contains("ZIP open error"),
            "today's format error is kept: {error}"
        );
        assert!(
            error.to_string().contains(&root.display().to_string()),
            "the failing diagnostic names the actual temp subdirectory: {error}"
        );
        drop(temp_root);
        assert!(!root.exists(), "a failed pack leaves no payload temp tree");
    }

    /// The payload is streamed into CAS from its temp file, so the SHA-256 the
    /// README records must be the digest of exactly the stored bytes. The tee
    /// hashes the same stream the CAS reads, and the CAS hash must match the
    /// in-memory path's hash for the same bytes.
    #[tokio::test]
    async fn streamed_payload_hash_equals_in_memory_hash() {
        let zip = synthetic_zip(&[("a.txt", b"aaa"), ("dir/b.bin", b"bbbb")]);
        let packed = pack_archive(
            &zip,
            Some(ARCHIVE_ZIP),
            ArchiveLayout::none(),
            "tool",
            None,
            None,
            &PackControl::isolated(),
        )
        .unwrap();
        let payload = std::fs::read(packed.payload_path()).unwrap();

        let cas = InMemoryCas::default();
        let in_memory = cas.put(payload.clone().into()).await.unwrap();
        let file = tokio::fs::File::open(packed.payload_path()).await.unwrap();
        let mut tee = Sha256Tee::new(file);
        let streamed = cas.put_stream(&mut tee).await.unwrap();

        assert_eq!(streamed, in_memory, "the streamed bytes address the same object");
        assert_eq!(
            tee.finish_hex(),
            sha256_hex(&payload),
            "the tee hashes exactly the bytes the CAS received"
        );
    }

    /// An `AsyncRead` that yields scripted chunks in order, then one scripted
    /// error, then EOF. A chunk larger than the caller's buffer is handed out
    /// in pieces, so a test can force partial reads without a real file.
    struct ScriptedReader {
        chunks: std::collections::VecDeque<Vec<u8>>,
        error: Option<std::io::Error>,
    }

    impl ScriptedReader {
        fn new(chunks: impl IntoIterator<Item = &'static [u8]>) -> Self {
            Self { chunks: chunks.into_iter().map(<[u8]>::to_vec).collect(), error: None }
        }

        fn failing(
            chunks: impl IntoIterator<Item = &'static [u8]>,
            kind: std::io::ErrorKind,
            message: &'static str,
        ) -> Self {
            Self {
                chunks: chunks.into_iter().map(<[u8]>::to_vec).collect(),
                error: Some(std::io::Error::new(kind, message)),
            }
        }
    }

    impl tokio::io::AsyncRead for ScriptedReader {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            let this = self.as_mut().get_mut();
            if let Some(chunk) = this.chunks.front_mut() {
                let take = chunk.len().min(buf.remaining());
                buf.put_slice(&chunk[..take]);
                chunk.drain(..take);
                if chunk.is_empty() {
                    this.chunks.pop_front();
                }
                return std::task::Poll::Ready(Ok(()));
            }
            if let Some(error) = this.error.take() {
                return std::task::Poll::Ready(Err(error));
            }
            std::task::Poll::Ready(Ok(()))
        }
    }

    /// A multi-chunk stream read through a two-column buffer is hashed whole:
    /// every partial read accumulates, and an empty read at EOF neither loses
    /// nor adds bytes.
    #[tokio::test]
    async fn sha256_tee_hashes_multi_chunk_and_partial_reads() {
        use tokio::io::AsyncReadExt as _;

        let reader = ScriptedReader::new([&b"ab"[..], &b"cde"[..], &b""[..]]);
        let mut tee = Sha256Tee::new(reader);
        let mut collected = Vec::new();
        let mut buf = [0u8; 2];
        loop {
            let read = tee.read(&mut buf).await.unwrap();
            if read == 0 {
                break;
            }
            collected.extend_from_slice(&buf[..read]);
        }
        assert_eq!(collected, b"abcde", "every chunk and the leftover byte are read");
        assert_eq!(tee.finish_hex(), sha256_hex(b"abcde"));
    }

    /// An empty stream hashes to the empty-input digest and reads EOF at once.
    #[tokio::test]
    async fn sha256_tee_hashes_an_empty_stream_to_the_empty_digest() {
        use tokio::io::AsyncReadExt as _;

        let mut tee = Sha256Tee::new(ScriptedReader::new(std::iter::empty()));
        let mut buf = [0u8; 4];
        assert_eq!(tee.read(&mut buf).await.unwrap(), 0);
        assert_eq!(tee.finish_hex(), sha256_hex(b""));
    }

    /// A read error is propagated, and only the bytes the reader yielded
    /// before it are hashed: the failed read contributes nothing.
    #[tokio::test]
    async fn sha256_tee_keeps_the_bytes_before_a_read_error_and_propagates_it() {
        use tokio::io::AsyncReadExt as _;

        let reader = ScriptedReader::failing(
            [&b"abc"[..]],
            std::io::ErrorKind::ConnectionReset,
            "stream reset",
        );
        let mut tee = Sha256Tee::new(reader);
        let mut buf = [0u8; 8];
        assert_eq!(tee.read(&mut buf).await.unwrap(), 3);
        let error = tee.read(&mut buf).await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
        assert_eq!(error.to_string(), "stream reset");
        assert_eq!(
            tee.finish_hex(),
            sha256_hex(b"abc"),
            "only the bytes the reader yielded are hashed"
        );
    }

    #[test]
    fn payload_temp_file_is_removed_on_success_and_error() {
        let zip = synthetic_zip(&[("a.txt", b"aaa")]);
        let packed = pack_archive(
            &zip,
            Some(ARCHIVE_ZIP),
            ArchiveLayout::none(),
            "tool",
            None,
            None,
            &PackControl::isolated(),
        )
        .unwrap();
        let success_root = packed.temp_root.path().to_path_buf();
        assert!(packed.payload_path().exists(), "the payload file exists while packed");
        drop(packed);
        assert!(!success_root.exists(), "the payload temp root is removed after success");

        let dir = mediapm_utils::temp::output_dir().expect("payload temp root");
        let error_root = dir.path().to_path_buf();
        let txz = synthetic_tar_xz(&[("x", &[0u8; 4])]);
        assert!(
            pack_archive_into(
                &txz,
                Some(ARCHIVE_ZIP),
                ArchiveLayout::none(),
                "tool",
                None,
                None,
                dir.path(),
                &PackControl::isolated(),
            )
            .is_err()
        );
        drop(dir);
        assert!(!error_root.exists(), "the payload temp root is removed after an error");
    }

    // ── Progress callback granularity ─────────────────────────────────
    //
    // These tests verify that archive extraction functions fire progress
    // callbacks at entry-level granularity (not just once per source).
    // Before the fix, the [process] progress bar only updated once per
    // downloaded source, freezing for seconds during extraction of large
    // archives. Per-entry callbacks give the bar smooth 20Hz updates.

    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Creates a counting local progress callback that ignores position values.
    fn counting_local_cb() -> (Box<dyn Fn(u64)>, Arc<AtomicUsize>) {
        let count = Arc::new(AtomicUsize::new(0));
        let cb = {
            let count = count.clone();
            move |_: u64| {
                count.fetch_add(1, Ordering::Relaxed);
            }
        };
        (Box::new(cb), count)
    }

    #[test]
    fn extract_zip_fires_per_entry_progress() {
        let entries: [(&str, &[u8]); 3] =
            [("small.bin", &[0u8; 50]), ("medium.bin", &[1u8; 200]), ("large.bin", &[2u8; 800])];
        let zip = synthetic_zip(&entries);
        let (cb, count) = counting_local_cb();
        extract_zip(&zip, 0, "test", Some(&cb)).unwrap();
        let call_count = count.load(Ordering::Relaxed);
        assert!(
            call_count >= entries.len(),
            "expected >= {} callbacks (one per zip entry), got {call_count}",
            entries.len(),
        );
    }

    #[test]
    fn extract_tar_gz_fires_per_entry_progress() {
        let entries: [(&str, &[u8]); 4] = [
            ("a.bin", &[0u8; 100]),
            ("b.bin", &[1u8; 200]),
            ("c.bin", &[2u8; 300]),
            ("d.bin", &[3u8; 400]),
        ];
        let tgz = synthetic_tar_gz(&entries);
        let (cb, count) = counting_local_cb();
        extract_tar_gz(&tgz, 0, "test", Some(&cb)).unwrap();
        let call_count = count.load(Ordering::Relaxed);
        assert!(
            call_count >= entries.len(),
            "expected >= {} callbacks (one per tar entry), got {call_count}",
            entries.len(),
        );
    }

    #[test]
    fn extract_tar_xz_fires_per_entry_progress() {
        let entries: [(&str, &[u8]); 3] =
            [("x.bin", &[0u8; 64]), ("y.bin", &[1u8; 128]), ("z.bin", &[2u8; 256])];
        let txz = synthetic_tar_xz(&entries);
        let (cb, count) = counting_local_cb();
        extract_tar_xz(&txz, 0, "test", Some(&cb)).unwrap();
        let call_count = count.load(Ordering::Relaxed);
        assert!(
            call_count >= entries.len(),
            "expected >= {} callbacks (one per tar entry), got {call_count}",
            entries.len(),
        );
    }

    // ── Sub-entry progress for large archives ─────────────────────
    //
    // These tests verify that extraction of a single large archive entry
    // fires multiple progress callbacks (sub-entry granularity), not just
    // one callback per entry.  A 200 KB hard-to-compress entry in a ZIP
    // with 64 KB read chunks produces ~4 chunk callbacks.  A 300 KB
    // hard-to-compress tar.gz entry triggers ~2 CountingReader callbacks
    // at SUB_ENTRY_CHUNK (64 KB) boundaries.

    #[test]
    fn extract_zip_large_entry_fires_multiple_sub_entry_callbacks() {
        let large = pseudo_random_buffer(200_000);
        let entries = [("large.bin", large.as_slice())];
        let zip = synthetic_zip(&entries);
        let (cb, count) = counting_local_cb();
        extract_zip(&zip, 0, "test", Some(&cb)).unwrap();
        let call_count = count.load(Ordering::Relaxed);
        assert!(
            call_count >= 5,
            "expected >=5 callbacks for large zip entry (entry-level + ~4 chunk), got {call_count}",
        );
    }

    #[test]
    fn extract_tar_gz_large_entry_fires_sub_entry_progress() {
        let large = pseudo_random_buffer(300_000);
        let entries = [("large.bin", large.as_slice())];
        let tgz = synthetic_tar_gz(&entries);
        let (cb, count) = counting_local_cb();
        extract_tar_gz(&tgz, 0, "test", Some(&cb)).unwrap();
        let call_count = count.load(Ordering::Relaxed);
        assert!(
            call_count >= 3,
            "expected >=3 callbacks for large tar.gz (entry-level + ~2 sub-entry), got {call_count}",
        );
    }

    // ── Progress monotonicity ────────────────────────────────────────
    //
    // These tests verify that extraction progress callbacks produce
    // monotonically non-decreasing position and constant total.  Before
    // the fix, ZIP extraction used decompressed sizes that could cause
    // backward jumps and total changes.

    use std::sync::Mutex;

    /// Records all progress positions for later analysis.
    struct PositionRecorder {
        positions: Arc<Mutex<Vec<u64>>>,
    }

    impl PositionRecorder {
        fn new() -> (Self, Box<dyn Fn(u64)>) {
            let positions: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
            let clone = Arc::clone(&positions);
            let cb = move |pos: u64| {
                clone.lock().unwrap().push(pos);
            };
            (Self { positions }, Box::new(cb))
        }

        fn positions(&self) -> Vec<u64> {
            self.positions.lock().unwrap().clone()
        }
    }

    #[test]
    fn extract_zip_progress_position_non_decreasing_and_total_constant() {
        let entries: [(&str, &[u8]); 4] = [
            ("a.bin", &[0u8; 100]),
            ("b.bin", &[1u8; 500]),
            ("c.bin", &[2u8; 200]),
            ("d.bin", &[3u8; 800]),
        ];
        let zip_bytes = synthetic_zip(&entries);
        let (recorder, cb) = PositionRecorder::new();

        extract_zip(&zip_bytes, 0, "test", Some(&cb)).expect("extract_zip should succeed");

        let positions = recorder.positions();
        assert!(!positions.is_empty(), "should have recorded at least one position");

        let mut prev_position = 0u64;

        for (i, pos) in positions.iter().enumerate() {
            assert!(
                *pos >= prev_position,
                "position decreased at position {i}: {pos} < {prev_position}"
            );
            prev_position = *pos;
        }
    }

    #[test]
    fn extract_tar_gz_progress_position_non_decreasing() {
        let entries: [(&str, &[u8]); 3] =
            [("x.bin", &[0u8; 256]), ("y.bin", &[1u8; 512]), ("z.bin", &[2u8; 128])];
        let tgz = synthetic_tar_gz(&entries);
        let (recorder, cb) = PositionRecorder::new();

        extract_tar_gz(&tgz, 0, "test", Some(&cb)).expect("extract_tar_gz should succeed");

        let positions = recorder.positions();
        assert_ne!(positions.len(), 0, "tar.gz extraction reports progress positions");

        let mut prev_pos = 0u64;
        for (i, pos) in positions.iter().enumerate() {
            assert!(*pos >= prev_pos, "position decreased at position {i}: {pos} < {prev_pos}");
            prev_pos = *pos;
        }
    }

    #[test]
    fn extract_tar_xz_progress_position_non_decreasing() {
        let entries: [(&str, &[u8]); 2] = [("a.bin", &[0u8; 200]), ("b.bin", &[1u8; 300])];
        let txz = synthetic_tar_xz(&entries);
        let (recorder, cb) = PositionRecorder::new();

        extract_tar_xz(&txz, 0, "test", Some(&cb)).expect("extract_tar_xz should succeed");

        let positions = recorder.positions();
        assert_ne!(positions.len(), 0, "tar.xz extraction reports progress positions");

        let mut prev_pos = 0u64;
        for (i, pos) in positions.iter().enumerate() {
            assert!(*pos >= prev_pos, "position decreased at position {i}: {pos} < {prev_pos}");
            prev_pos = *pos;
        }
    }

    /// Fetch-phase progress with known `expected_size` values: position should
    /// never decrease, and position should never exceed total (the suffix-
    /// expected estimate).  Total may decrease as remaining-expected narrows
    /// (the intentional "ASAP lower-bound" design).
    ///
    /// Every source is served from the content cache under its own `mock://`
    /// URL, so the phase runs without a server while each source still reports
    /// bytes of its own.
    #[tokio::test]
    async fn fetch_progress_monotonic_with_known_sizes() {
        use crate::cache_user_level::UserLevelCache;

        let cache_root = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache =
            UserLevelCache::open(cache_root.path(), "tools.json", crate::cache::ENTRY_TTL_SECONDS)
                .await
                .expect("open UserLevelCache");

        let mut sources = Vec::new();
        for (os, len) in [("linux", 100usize), ("macos", 200), ("windows", 150)] {
            let url = format!("mock://{os}");
            let payload = vec![0u8; len];
            cache.store_bytes("default", &url, &payload).await;
            sources.push(ResolvedSource {
                os: os.to_string(),
                arch: host_arch_label(),
                producer: SourceProducer::Fetch { urls: vec![url] },
                expected_size: Some(len as u64),
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            });
        }
        let fetch = ResolvedToolFetch { tool_id: "test-tool".to_string(), sources };

        let snapshots: Arc<std::sync::Mutex<Vec<ProviderProgressSnapshot>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let snap_clone = Arc::clone(&snapshots);
        let cb: Option<ProviderProgressCallback> = Some(Arc::new(move |snap| {
            snap_clone.lock().unwrap().push(snap);
        }));

        let result = fetch_tool_sources(&fetch, &cache, "default", cb, &TaskPool::new())
            .await
            .expect("fetch should succeed");
        assert_eq!(result.entries.len(), 3, "every cached source yields an entry");

        let all = snapshots.lock().unwrap().clone();
        assert!(!all.is_empty(), "should have recorded at least one fetch snapshot");

        let mut prev_pos = 0u64;
        let mut prev_items = 0u64;
        for (i, snap) in all.iter().enumerate() {
            let pos = snap.bytes.0;
            let tot = snap.bytes.1;
            assert!(pos >= prev_pos, "position decreased at snapshot {i}: {pos} < {prev_pos}");
            assert!(pos <= tot, "position {pos} exceeds total {tot} at snapshot {i}");
            assert!(
                snap.items.0 >= prev_items,
                "items counter decreased at snapshot {i}: {} < {prev_items}",
                snap.items.0
            );
            prev_pos = pos;
            prev_items = snap.items.0;
        }
        assert_eq!(prev_items, 3, "three sources must all be counted as completed");
        assert_eq!(
            all.last().map(|snap| snap.state),
            Some(ProviderProgressState::Finalizing),
            "the final fetch snapshot declares finalization"
        );
        cache.shutdown().await;
    }

    /// The fetch progress `items` counter counts *completed sources*, never a
    /// single future's index. Under `buffer_unordered(N)` several futures are
    /// in flight, so a per-future index would make the rendered `{n}/{total}`
    /// prefix oscillate backwards (e.g. `3/3` from a fast source, then `1/3`
    /// from a slower one still streaming).
    ///
    /// # Why the endpoint assertion is on the maximum, not the last element
    ///
    /// [`fire_fetch_chunk_progress`] loads `completed` and *then* invokes the
    /// callback, so the load and the resulting push into the collected vector
    /// are not one atomic step. A thread that loads `2` and is descheduled
    /// before its callback runs can therefore push `(2, total)` *after* a
    /// thread that already pushed `(3, total)`, making the vector's last
    /// element an arbitrary stale sample. Asserting on that last element made
    /// this test fail on its own scheduling noise (measured 2/200 runs) with
    /// no defect present.
    ///
    /// The endpoint property that actually holds — and that the counter bug
    /// would break — is that some report observes every source as completed:
    /// whichever thread performs the final `fetch_add` to `total` loads
    /// `total` in the fire that follows it, so the maximum is pinned at
    /// `total`. That is deterministic, and
    /// [`fetch_items_counter_reports_the_completed_count_exactly`] pins the
    /// load-to-snapshot mapping without any threads at all.
    #[test]
    fn fetch_items_counter_never_decreases_under_concurrent_reporting() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let completed = Arc::new(AtomicU64::new(0));
        let total_sources = 3u64;
        let mut budget_inner = MultiItemBudget::new();
        for _ in 0..total_sources {
            budget_inner.add_item(0);
        }
        let budget = Arc::new(budget_inner);

        let seen: Arc<std::sync::Mutex<Vec<(u64, u64)>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_cb = Arc::clone(&seen);
        let cb: ProviderProgressCallback = Arc::new(move |snap| {
            seen_cb.lock().unwrap().push(snap.items);
        });

        let mut handles = Vec::new();
        for _ in 0..total_sources {
            let completed = Arc::clone(&completed);
            let budget = Arc::clone(&budget);
            let cb = Arc::clone(&cb);
            handles.push(std::thread::spawn(move || {
                for _ in 0..200 {
                    fire_fetch_chunk_progress(
                        &cb,
                        &completed,
                        total_sources,
                        &budget,
                        ProviderProgressState::Active,
                    );
                }
                completed.fetch_add(1, Ordering::AcqRel);
                fire_fetch_chunk_progress(
                    &cb,
                    &completed,
                    total_sources,
                    &budget,
                    ProviderProgressState::Active,
                );
            }));
        }
        for h in handles {
            h.join().expect("reporter thread panicked");
        }

        let all = seen.lock().unwrap().clone();
        assert!(!all.is_empty(), "no snapshots were emitted");
        // The per-thread contiguous blocks are monotone, but interleaving across
        // threads can place earlier snapshots after later ones in the collected
        // vec. Verify the weaker but correct invariant: every snapshot is within
        // [0, total_sources], and the highest value observed reaches
        // total_sources (the final `fetch_add` is always followed by a fire
        // that reads it, so the maximum is deterministic where the last
        // collected element is not).
        let mut max_items = 0u64;
        for (i, (items, total)) in all.iter().enumerate() {
            assert_eq!(*total, total_sources, "snapshot {i}: wrong total");
            assert!(
                *items <= total_sources,
                "snapshot {i}: items {items} exceeds total {total_sources}"
            );
            max_items = max_items.max(*items);
        }
        assert_eq!(max_items, total_sources, "some report must observe every source completed");
    }

    /// Deterministic counterpart to
    /// [`fetch_items_counter_never_decreases_under_concurrent_reporting`]:
    /// pins the exact `completed` count to `snapshot.items` mapping with no
    /// threads involved, so a regression that reports a per-future index (or
    /// any value other than the live completed count) fails on the first
    /// mismatched step instead of depending on scheduler luck.
    #[test]
    fn fetch_items_counter_reports_the_completed_count_exactly() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let total_sources = 4u64;
        let completed = AtomicU64::new(0);
        let mut budget_inner = MultiItemBudget::new();
        for _ in 0..total_sources {
            budget_inner.add_item(0);
        }
        let budget = budget_inner;

        let seen: Arc<std::sync::Mutex<Vec<(u64, u64)>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let cb: ProviderProgressCallback = Arc::new({
            let seen = Arc::clone(&seen);
            move |snap: ProviderProgressSnapshot| {
                seen.lock().unwrap().push(snap.items);
            }
        });

        for expected in 0..=total_sources {
            fire_fetch_chunk_progress(
                &cb,
                &completed,
                total_sources,
                &budget,
                ProviderProgressState::Active,
            );
            assert_eq!(
                *seen.lock().unwrap().last().expect("snapshot emitted"),
                (expected, total_sources),
                "snapshot must report the live completed count, never a per-future index"
            );
            if expected < total_sources {
                completed.fetch_add(1, Ordering::AcqRel);
            }
        }
    }

    // ── Empty fetch set regression test ──────────────────────────────
    //
    // A builtin tool resolves to no sources at all. `fetch_tool_sources` still
    // has to complete: without the `.max(1)` capacity floor,
    // `buffer_unordered(0)` never polls an empty stream and the
    // `.collect().await` never completes.

    /// A tool with no sources fetches to an empty entry list.
    ///
    /// This is the shape a builtin tool resolves to — its step carries no
    /// command parts and its implementation runs in-process — so the pipeline
    /// must pass it through rather than hang or reach the network.
    #[tokio::test]
    async fn fetching_a_tool_with_no_sources_yields_no_entries() {
        let (cache, _cache_dir) = open_tools_cache().await;
        let fetch = ResolvedToolFetch { tool_id: "echo".to_string(), sources: Vec::new() };

        let downloaded = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            fetch_tool_sources(&fetch, &cache, "tools", None, &TaskPool::new()),
        )
        .await
        .expect("fetch_tool_sources must not hang on an empty source list")
        .expect("a tool with no sources fetches to nothing");

        assert!(downloaded.entries.is_empty(), "no source, no entry: {:?}", downloaded.entries);
        assert_eq!(downloaded.cached_count, 0, "nothing was looked up");
        assert!(downloaded.warnings.is_empty(), "nothing was tried: {:?}", downloaded.warnings);
        cache.shutdown().await;
    }

    // ── Counting mechanism regression tests ─────────────────────────
    //
    // These tests verify the byte-counting behavior of extraction and
    // packing helpers. All tests pass with the CURRENT code (pre-Phase 3
    // chunk-policy changes).

    #[test]
    fn counting_reader_tracks_exact_compressed_bytes() {
        // Feed 1 MB of data through CountingReader and verify consumed == 1 MB.
        let data = vec![0xABu8; 1_000_000];
        let consumed = AtomicU64::new(0);
        let positions: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let positions_clone = Arc::clone(&positions);
        let cb = move |pos: u64| {
            positions_clone.lock().unwrap().push(pos);
        };
        {
            let reader = CountingReader {
                cursor: std::io::Cursor::new(&data[..]),
                bytes_read: &consumed,
                last_cb_pos: AtomicU64::new(0),
                progress_cb: Some(&cb),
            };
            // Read all bytes through CountingReader.
            let mut buf = Vec::new();
            std::io::Read::by_ref(&mut std::io::Read::take(reader, u64::MAX))
                .read_to_end(&mut buf)
                .unwrap();
        }
        assert_eq!(
            consumed.load(Ordering::Acquire),
            1_000_000,
            "CountingReader should track exactly all bytes consumed"
        );
        let recorded = positions.lock().unwrap();
        assert!(!recorded.is_empty(), "CountingReader should have fired at least one callback");
        for (i, pos) in recorded.iter().enumerate() {
            assert!(*pos <= 1_000_000, "position {pos} should never exceed total at callback {i}");
        }
    }

    #[test]
    fn gzdecoder_with_counting_reader_tracks_consumption() {
        // Compress 500 KB via GzEncoder, decompress through GzDecoder +
        // CountingReader, verify consumed >= original size (gzip framing
        // adds ~20-40 bytes overhead, so consumed > original).
        use flate2::Compression;
        use flate2::write::GzEncoder;
        use std::io::Write;

        let original = vec![0x42u8; 500_000];
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&original).unwrap();
        let compressed = encoder.finish().unwrap();
        assert!(compressed.len() < original.len(), "gzip should compress 500 KB of uniform bytes");

        let consumed = AtomicU64::new(0);
        let reader = CountingReader {
            cursor: std::io::Cursor::new(&compressed[..]),
            bytes_read: &consumed,
            last_cb_pos: AtomicU64::new(0),
            progress_cb: None,
        };
        let decoder = flate2::read::GzDecoder::new(reader);
        let mut decompressed = Vec::new();
        std::io::Read::by_ref(&mut std::io::Read::take(decoder, u64::MAX))
            .read_to_end(&mut decompressed)
            .unwrap();

        assert_eq!(decompressed.len(), original.len(), "decompressed data should match original");
        assert!(
            consumed.load(Ordering::Acquire) <= compressed.len() as u64,
            "CountingReader consumed {} should not exceed compressed input size {}",
            consumed.load(Ordering::Acquire),
            compressed.len()
        );
        // GzDecoder consumes all compressed data to fully decompress,
        // so consumed should be the compressed size (or very close).
        assert!(
            usize::try_from(consumed.load(Ordering::Acquire))
                .expect("consumed byte count fits usize")
                >= compressed.len() - 100,
            "CountingReader consumed {} should be close to compressed size {}",
            consumed.load(Ordering::Acquire),
            compressed.len()
        );
    }

    #[test]
    fn zip_extraction_end_position_equals_entry_compressed() {
        // Extract a synthetic ZIP, verify the final callback position equals
        // the sum of entry compressed sizes.
        use std::io::Write;
        use zip::ZipWriter;
        use zip::write::SimpleFileOptions;

        // Build ZIP with entries of known sizes.
        let mut zip_buf = Vec::new();
        let entry_data: [(&str, &[u8]); 3] =
            [("a.bin", &[0xAAu8; 1000]), ("b.bin", &[0xBBu8; 2000]), ("c.bin", &[0xCCu8; 3000])];
        {
            let mut writer = ZipWriter::new(std::io::Cursor::new(&mut zip_buf));
            for (name, data) in &entry_data {
                writer.start_file(*name, SimpleFileOptions::default()).expect("start zip entry");
                writer.write_all(data).expect("write zip entry");
            }
            writer.finish().expect("finish zip");
        }
        // Compute expected compressed total from central directory.
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(&zip_buf)).unwrap();
        let expected_total: u64 =
            (0..archive.len()).map(|i| archive.by_index(i).unwrap().compressed_size()).sum();

        let positions: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let positions_clone = Arc::clone(&positions);
        let cb = move |pos: u64| {
            positions_clone.lock().unwrap().push(pos);
        };
        extract_zip(&zip_buf, 0, "test", Some(&cb)).expect("extract_zip");

        let recorded = positions.lock().unwrap();
        assert!(!recorded.is_empty(), "should have recorded positions");
        let last_pos = *recorded.last().unwrap();
        assert_eq!(
            last_pos, expected_total,
            "final callback position {last_pos} should equal total compressed size {expected_total}"
        );
    }

    #[test]
    fn zip_position_never_exceeds_entry_total() {
        // Like zip_extraction_end_position_equals_entry_compressed but
        // verify EVERY snapshot: position ≤ total and position is
        // non-decreasing.
        let entry_data: [(&str, &[u8]); 4] = [
            ("a.bin", &[0xAAu8; 5000]),
            ("b.bin", &[0xBBu8; 1000]),
            ("c.bin", &[0xCCu8; 2000]),
            ("d.bin", &[0xDDu8; 8000]),
        ];
        let zip_buf = synthetic_zip(&entry_data);

        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(&zip_buf)).unwrap();
        let expected_total: u64 =
            (0..archive.len()).map(|i| archive.by_index(i).unwrap().compressed_size()).sum();
        drop(archive);

        let positions: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let positions_clone = Arc::clone(&positions);
        let cb = move |pos: u64| {
            positions_clone.lock().unwrap().push(pos);
        };
        extract_zip(&zip_buf, 0, "test", Some(&cb)).expect("extract_zip");

        let recorded = positions.lock().unwrap();
        assert!(!recorded.is_empty(), "should have recorded positions");
        let mut prev = 0u64;
        for (i, &pos) in recorded.iter().enumerate() {
            assert!(pos >= prev, "position decreased at callback {i}: {pos} < {prev}");
            assert!(
                pos <= expected_total,
                "position {pos} exceeds total {expected_total} at callback {i}"
            );
            prev = pos;
        }
        let last_pos = *recorded.last().unwrap();
        assert_eq!(
            last_pos, expected_total,
            "final position {last_pos} should equal total compressed size {expected_total}"
        );
    }

    /// Reads the central-directory sizes of a single-entry ZIP as
    /// `(compressed, decompressed)`. The extraction estimate is defined in
    /// terms of these two numbers, so a test reads them from the archive it
    /// built rather than assuming a compression ratio.
    fn single_entry_zip_sizes(zip_bytes: &[u8]) -> (u64, u64) {
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(zip_bytes)).unwrap();
        assert_eq!(archive.len(), 1, "fixture should hold exactly one entry");
        let entry = archive.by_index(0).unwrap();
        (entry.compressed_size(), entry.size())
    }

    /// Extracts `zip_bytes` and returns every position the extraction callback
    /// reported, in order.
    fn extract_zip_positions(zip_bytes: &[u8]) -> Vec<u64> {
        let positions: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&positions);
        let cb = move |pos: u64| {
            recorder.lock().unwrap().push(pos);
        };
        extract_zip(zip_bytes, 0, "test", Some(&cb)).expect("extract_zip");
        positions.lock().unwrap().clone()
    }

    /// Upper bound on what a single read of a ZIP entry can hand back.
    /// `extract_zip` reads each entry through a buffer of this size, so one
    /// read advances the decompressed byte count by no more than this. A
    /// change to that read buffer widens the bound derived from it.
    const ZIP_READ_BUFFER_MAX: u64 = 65_536;

    /// The endpoint of the ZIP proportional estimate is exact, not rounded.
    /// Once an entry has been read to its end the estimate reports that
    /// entry's compressed size to the byte. The closing callback fires the
    /// cumulative total rather than the estimate, so a truncated estimate
    /// would leave the final reported value correct while the estimate itself
    /// fell short. Pinning the second-to-last position is what separates the
    /// two.
    #[test]
    fn zip_proportional_estimate_is_exact_at_the_entry_endpoint() {
        let payload = pseudo_random_buffer(200_000);
        let zip_bytes = synthetic_zip(&[("large.bin", payload.as_slice())]);
        let (entry_compressed, _entry_decompressed) = single_entry_zip_sizes(&zip_bytes);

        let positions = extract_zip_positions(&zip_bytes);

        // 200 KB through a 64 KiB read buffer takes at least four reads, so
        // the estimate reports at least four in-entry positions before the
        // single closing callback.
        assert!(
            positions.len() >= 5,
            "expected in-entry estimates ahead of the closing callback, got {} positions",
            positions.len()
        );

        let last_estimate = positions[positions.len() - 2];
        assert_eq!(
            last_estimate, entry_compressed,
            "the last in-entry estimate should land exactly on the entry's compressed size"
        );
        assert_eq!(
            positions[positions.len() - 1],
            entry_compressed,
            "the closing callback should report the same entry total"
        );
    }

    /// Mid-entry, the ZIP estimate is a projection of the bytes written so far
    /// through the entry's own compression ratio, and that bounds it two ways:
    /// it stays under the entry's compressed cost until the entry finishes,
    /// and between two consecutive reports it advances by no more than one
    /// read buffer's worth of that ratio. Both bounds hold whatever chunk
    /// sizes the reader returns, so the test pins the ratio the estimate walks
    /// at rather than the reads that produced it.
    ///
    /// How far the estimate sits from the compressed bytes the deflate
    /// decoder really consumed cannot be asserted at all: the zip crate
    /// exposes no count of consumed compressed bytes, so there is no ground
    /// truth to compare against.
    #[test]
    fn zip_proportional_estimate_advances_at_the_uniform_ratio_mid_entry() {
        // Compressible content keeps the entry ratio far below one, so an
        // estimate that tracked decompressed bytes instead of the ratio would
        // overshoot both bounds here.
        let payload = vec![0xAAu8; 200_000];
        let zip_bytes = synthetic_zip(&[("large.bin", payload.as_slice())]);
        let (entry_compressed, entry_decompressed) = single_entry_zip_sizes(&zip_bytes);

        let positions = extract_zip_positions(&zip_bytes);
        assert!(
            positions.len() >= 3,
            "expected the closing callback and an exact estimate ahead of it, got {} positions: \
             {positions:?}",
            positions.len()
        );
        // The last two positions are the exact endpoint estimate and the
        // closing callback. Everything before them was reported while the
        // entry was still being read.
        let mid_entry = &positions[..positions.len() - 2];

        assert!(
            !mid_entry.is_empty(),
            "the fixture needs a multi-read entry to report a mid-entry position, got {positions:?}"
        );

        // Truncating division can carry one unit between the two terms of a
        // difference, hence the +1.
        let max_step = ZIP_READ_BUFFER_MAX * entry_compressed / entry_decompressed + 1;

        for (i, &value) in mid_entry.iter().enumerate() {
            assert!(
                value < entry_compressed,
                "mid-entry position {value} (index {i}) already reached the entry total \
                 {entry_compressed} before the entry finished"
            );
            if i > 0 {
                let previous = mid_entry[i - 1];
                assert!(
                    value >= previous,
                    "mid-entry position went backwards (index {i}): {value} < {previous}"
                );
                let step = value - previous;
                assert!(
                    step <= max_step,
                    "mid-entry position advanced by {step} (index {i}), more than one read of \
                     {ZIP_READ_BUFFER_MAX} bytes projected at ratio \
                     {entry_compressed}/{entry_decompressed} allows ({max_step})"
                );
            }
        }
    }

    #[test]
    fn compress_budget_total_matches_output_size() {
        // The compress callback fires at content byte position (sum of file
        // payloads), not at the final ZIP output size (central directory and
        // EOCD overhead are appended after all entries). The final position
        // equals the total content size.
        let content_sizes: [(&str, usize); 3] =
            [("large.bin", 100_000), ("small.bin", 500), ("nested/data.bin", 2000)];
        let expected_uncompressed_total: u64 =
            content_sizes.iter().map(|(_, size)| *size as u64).sum();
        let bodies: Vec<(&str, Vec<u8>)> =
            content_sizes.iter().map(|(name, size)| (*name, vec![0x11u8; *size])).collect();
        let entries: Vec<(&str, &[u8])> =
            bodies.iter().map(|(name, body)| (*name, body.as_slice())).collect();
        let tgz = synthetic_tar_gz(&entries);

        let positions: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let positions_clone = Arc::clone(&positions);
        let cb = move |pos: u64| {
            positions_clone.lock().unwrap().push(pos);
        };

        let packed = pack_archive(
            &tgz,
            Some(ARCHIVE_TAR_GZ),
            ArchiveLayout::none(),
            "test",
            None,
            Some(&cb),
            &PackControl::isolated(),
        )
        .unwrap();
        assert_eq!(packed.content_bytes, expected_uncompressed_total);

        let recorded = positions.lock().unwrap();
        assert!(!recorded.is_empty(), "should have recorded at least one position");
        let last_pos = *recorded.last().unwrap();
        assert_eq!(
            last_pos, expected_uncompressed_total,
            "final callback position {last_pos} should equal uncompressed total {expected_uncompressed_total} (ZIP central directory overhead is not tracked)"
        );
    }

    #[test]
    fn compress_monotonic_non_decreasing() {
        // Position never decreases while members are written to the payload.
        let a = vec![0xAAu8; 10_000];
        let b = vec![0xBBu8; 20_000];
        let c = vec![0xCCu8; 30_000];
        let zip = synthetic_zip(&[("a.bin", &a), ("b.bin", &b), ("c.bin", &c)]);

        let positions: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let positions_clone = Arc::clone(&positions);
        let cb = move |pos: u64| {
            positions_clone.lock().unwrap().push(pos);
        };

        let packed = pack_archive(
            &zip,
            Some(ARCHIVE_ZIP),
            ArchiveLayout::none(),
            "test",
            None,
            Some(&cb),
            &PackControl::isolated(),
        )
        .unwrap();
        assert_eq!(packed.content_bytes, 60_000);

        let recorded = positions.lock().unwrap();
        assert!(!recorded.is_empty(), "should have recorded at least one position");
        let mut prev = 0u64;
        for (i, &pos) in recorded.iter().enumerate() {
            assert!(pos >= prev, "position decreased at callback {i}: {pos} < {prev}");
            prev = pos;
        }
    }

    // ── estimate_uncompressed_size ─────────────────────────────────

    #[test]
    fn estimate_uncompressed_size_reports_expected_bytes() {
        let zip = synthetic_zip(&[
            ("a.bin", &[0u8; 100]),
            ("b.bin", &[1u8; 200]),
            ("c.bin", &[2u8; 300]),
        ]);
        assert_eq!(
            estimate_uncompressed_size(&zip, Some("zip")),
            600,
            "ZIP sums uncompressed sizes"
        );

        let tgz_entries: [(&str, &[u8]); 1] = [("x.bin", &[0u8; 1000])];
        let tgz = synthetic_tar_gz(&tgz_entries);
        let expected_tar: u64 = tgz_entries
            .iter()
            .map(|(_, c)| 512 + (c.len() as u64).div_ceil(512) * 512)
            .sum::<u64>()
            + 1024;
        let tgz_estimate = estimate_uncompressed_size(&tgz, Some("tar.gz"));
        assert!(tgz_estimate > tgz.len() as u64, "tar.gz ISIZE exceeds compressed size");
        assert_eq!(tgz_estimate, expected_tar, "tar.gz ISIZE matches tar stream size");

        let xz_entries: [(&str, &[u8]); 1] = [("y.bin", &[0u8; 500])];
        let xz_archive = synthetic_tar_xz(&xz_entries);
        let xz_expected: u64 =
            xz_entries.iter().map(|(_, c)| 512 + (c.len() as u64).div_ceil(512) * 512).sum::<u64>()
                + 1024;
        let xz_estimate = estimate_uncompressed_size(&xz_archive, Some("tar.xz"));
        assert!(xz_estimate > xz_archive.len() as u64, "tar.xz index exceeds compressed size");
        assert_eq!(xz_estimate, xz_expected, "tar.xz index matches tar stream size");

        let bytes = [0u8; 100];
        assert_eq!(estimate_uncompressed_size(&bytes, None), 0, "None format returns 0");
        assert_eq!(
            estimate_uncompressed_size(&bytes, Some("exe")),
            100,
            "unknown format returns compressed len"
        );
    }

    // ── Property-based tests (proptest) ───────────────────────────────

    use super::super::helpers::build_os_conditional_selector;
    use proptest::prelude::*;

    proptest! {
        /// `infer_archive_format` is deterministic: same input always yields
        /// the same output.
        #[test]
        fn infer_archive_format_deterministic(url: String) {
            let result1 = infer_archive_format(&url);
            let result2 = infer_archive_format(&url);
            assert_eq!(result1, result2);
        }

        /// URLs with recognised extensions are classified correctly.
        #[test]
        fn infer_archive_format_known_patterns(
            stem in "[a-z]+",
            ext in ".tar.xz|.tar.gz|.tgz|.zip",
        ) {
            let url = format!("https://example.com/{stem}{ext}");
            let result = infer_archive_format(&url);
            if ext == ".tar.xz" {
                assert_eq!(result, Some(ARCHIVE_TAR_XZ));
            } else if ext == ".tar.gz" || ext == ".tgz" {
                assert_eq!(result, Some(ARCHIVE_TAR_GZ));
            } else if ext == ".zip" {
                assert_eq!(result, Some(ARCHIVE_ZIP));
            }
        }

        /// `build_os_conditional_selector` includes every OS/path entry.
        #[test]
        fn build_os_conditional_selector_roundtrip(
            entries in prop::collection::btree_map(
                "(linux|macos|windows)".prop_filter("OS must be non-empty", |s| !s.is_empty()),
                "[a-zA-Z0-9._/-]+",
                0..4,
            )
        ) {
            let selector = build_os_conditional_selector(&entries);
            if entries.is_empty() {
                assert_eq!(selector, "", "empty map should produce empty string");
                return Ok(());
            }
            for (os, path) in &entries {
                let expected_fragment = format!("{os}/{path}");
                assert!(
                    selector.contains(&expected_fragment),
                    "selector {selector:?} should contain {expected_fragment:?}"
                );
            }
            if entries.len() == 1 {
                // Single entry collapses to a plain path (no template wrapper).
                let (os, path) = entries.iter().next().unwrap();
                assert_eq!(selector, format!("{os}/{path}"));
            } else {
                assert!(selector.starts_with("${context.os == \""),
                    "multi-OS selector should start with template syntax: {selector:?}");
                assert!(selector.ends_with('}'),
                    "multi-OS selector should end with '}}': {selector:?}");
            }
        }

        /// `find_file_relative` symmetry: if a file exists at `{dir}/{path}`,
        /// searching for its name finds it, and the returned relative path
        /// resolves back to the absolute path when joined with root.
        #[test]
        fn find_file_relative_symmetry(
            _dir_name in "[a-z]{1,8}",
            file_name in "[a-z]{1,8}\\.txt",
            depth in 0..3usize,
        ) {
            let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
            let root = dir.path();

            // Build nested directory structure up to `depth`.
            let mut sub_path = std::path::PathBuf::new();
            for i in 0..depth {
                sub_path.push(format!("sub{i}"));
            }
            let target_dir = root.join(&sub_path);
            std::fs::create_dir_all(&target_dir).unwrap();

            // Create the target file.
            let abs_file_path = target_dir.join(&file_name);
            std::fs::write(&abs_file_path, b"content").unwrap();

            // Search for it.
            let found = find_file_relative(root, root, &file_name);
            prop_assert!(found.is_some(),
                "file {:?} at {:?} should be found under {:?}", file_name, abs_file_path, root);

            let relative = found.unwrap();
            // The relative path + root should equal the absolute file path.
            let reconstructed = root.join(&relative);
            prop_assert_eq!(reconstructed.clone(), abs_file_path.clone(),
                "reconstructed path {:?} should match {:?}", reconstructed, abs_file_path);
        }
    }

    // ── ConfigVersionSpec serde round-trip ─────────────────────────────
    //
    // ConfigVersionSpec uses custom Serialize/Deserialize so unit variants
    // serialize to/from JSON strings "latest" and "inherit" (matching the
    // Nickel schema).

    #[test]
    fn config_version_spec_serde_round_trips_and_rejects() {
        use super::{ConfigVersionSpec, VersionSpecFields};

        for (json, expected) in [
            (serde_json::json!("latest"), ConfigVersionSpec::Latest),
            (serde_json::json!("inherit"), ConfigVersionSpec::Inherit),
            (
                serde_json::json!({"vcs_hash": "abc123"}),
                ConfigVersionSpec::Exact(VersionSpecFields {
                    vcs_hash: Some("abc123".into()),
                    version: None,
                    tag: None,
                }),
            ),
            (
                serde_json::json!({"version": "1.0"}),
                ConfigVersionSpec::Exact(VersionSpecFields {
                    vcs_hash: None,
                    version: Some("1.0".into()),
                    tag: None,
                }),
            ),
            (
                serde_json::json!({"tag": "v1.2.3"}),
                ConfigVersionSpec::Exact(VersionSpecFields {
                    vcs_hash: None,
                    version: None,
                    tag: Some("v1.2.3".into()),
                }),
            ),
            (
                serde_json::json!({"vcs_hash": "abc", "version": "1.0", "tag": "v1.0"}),
                ConfigVersionSpec::Exact(VersionSpecFields {
                    vcs_hash: Some("abc".into()),
                    version: Some("1.0".into()),
                    tag: Some("v1.0".into()),
                }),
            ),
        ] {
            let spec: ConfigVersionSpec = serde_json::from_value(json.clone()).expect("valid spec");
            assert_eq!(spec, expected, "decoded {json}");
            assert_eq!(serde_json::to_value(&spec).expect("serialize"), json, "round-trip {json}");
        }

        let empty: Result<ConfigVersionSpec, _> = serde_json::from_value(serde_json::json!({}));
        let err = empty.expect_err("empty object should fail deserialization").to_string();
        assert!(err.contains("at least one"), "error should mention at least one field: {err}");
        let unknown: Result<ConfigVersionSpec, _> =
            serde_json::from_value(serde_json::json!({"vcs_hash": "abc", "unknown": "x"}));
        assert!(unknown.is_err(), "unknown fields should be rejected");
    }

    // ── dual-arch slots, checksum chains, exhaustion ───────────────────

    /// Computes the lowercase hex SHA-256 of `bytes`, the digest format the
    /// sibling `.sha256` endpoints serve.
    fn sha256_hex(bytes: &[u8]) -> String {
        use sha2::Digest;
        format!("{:x}", sha2::Sha256::digest(bytes))
    }

    /// Opens a hermetic user-level cache with a `tools` domain, for the
    /// fetch-phase tests below.
    async fn open_tools_cache()
    -> (crate::cache_user_level::UserLevelCache, mediapm_utils::temp::ManagedTempDir) {
        let dir = mediapm_utils::temp::cache_dir().expect("cache dir");
        let cache = crate::cache::Cache::open(
            dir.path(),
            &[crate::cache::CacheDomainConfig {
                domain: "tools".to_string(),
                index_file_name: "tools.json".to_string(),
                entry_ttl_seconds: crate::cache::ENTRY_TTL_SECONDS,
                index_schema_ref: None,
            }],
        )
        .await
        .expect("cache open");
        (crate::cache_user_level::UserLevelCache::from_cache(cache), dir)
    }

    #[tokio::test]
    async fn chain_prefers_local_file_before_network() {
        use wiremock::MockServer;

        let server = MockServer::start().await;
        let dir = mediapm_utils::temp::cache_dir().expect("temp dir");
        let local = dir.path().join("tool.bin");
        std::fs::write(&local, b"local-payload").expect("write local");

        let fetch = ResolvedToolFetch {
            tool_id: "demo".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Chain {
                    candidates: vec![
                        PayloadCandidate::LocalFile { path: local.clone() },
                        PayloadCandidate::Fetch {
                            urls: vec![format!("{}/should-not-hit.bin", server.uri())],
                        },
                    ],
                },
                expected_size: None,
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };

        let (cache, _cache_dir) = open_tools_cache().await;
        let downloaded =
            fetch_tool_sources_with_resolver(&fetch, &cache, "tools", None, &TaskPool::new(), None)
                .await
                .expect("local file wins");

        assert_eq!(downloaded.entries[0].bytes.as_ref(), b"local-payload");
        assert_eq!(
            downloaded.entries[0].actual_url.as_deref(),
            Some(local.display().to_string().as_str())
        );
        assert_eq!(downloaded.cached_count, 0);
        assert!(downloaded.warnings.is_empty(), "no warnings: {:?}", downloaded.warnings);
        let requests = server.received_requests().await.unwrap_or_default();
        assert!(
            requests.is_empty(),
            "network must not be called when local file wins: {requests:?}"
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn chain_tries_next_candidate_after_missing_local_file() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/tool.bin"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"remote-payload"))
            .mount(&server)
            .await;

        let missing = std::path::PathBuf::from("/definitely/missing/mediapm-test-tool.bin");
        let url = format!("{}/tool.bin", server.uri());
        let fetch = ResolvedToolFetch {
            tool_id: "demo".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Chain {
                    candidates: vec![
                        PayloadCandidate::LocalFile { path: missing.clone() },
                        PayloadCandidate::Fetch { urls: vec![url.clone()] },
                    ],
                },
                expected_size: None,
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };

        let (cache, _cache_dir) = open_tools_cache().await;
        let downloaded =
            fetch_tool_sources_with_resolver(&fetch, &cache, "tools", None, &TaskPool::new(), None)
                .await
                .expect("fetch candidate wins");

        assert_eq!(downloaded.entries[0].bytes.as_ref(), b"remote-payload");
        assert_eq!(downloaded.entries[0].actual_url.as_deref(), Some(url.as_str()));
        assert_eq!(downloaded.cached_count, 0);
        assert!(
            downloaded.warnings.is_empty(),
            "miss is a notice, not a warning: {:?}",
            downloaded.warnings
        );
        assert_eq!(
            downloaded.notices.len(),
            1,
            "covered local failure should be reported as a notice: {:?}",
            downloaded.notices
        );
        let notice = &downloaded.notices[0];
        assert!(notice.contains("local file"), "names local stage: {notice}");
        assert!(notice.contains(&missing.display().to_string()), "names missing path: {notice}");
        assert!(notice.contains("candidate not found"), "states candidate not found: {notice}");
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn chain_tries_next_candidate_after_fetch_failure() {
        use wiremock::MockServer;

        struct Resolver;
        impl PayloadStageResolver for Resolver {
            fn resolve<'a>(
                &'a self,
                _stage: &'a ExternalPayloadStage,
            ) -> std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = Result<Option<ExternalPayloadResult>, String>>
                        + Send
                        + 'a,
                >,
            > {
                Box::pin(async {
                    Ok(Some(ExternalPayloadResult {
                        bytes: b"generated-payload".to_vec(),
                        actual_url: Some("generated://demo".to_string()),
                        cached: false,
                    }))
                })
            }
        }

        let server = MockServer::start().await; // no routes mounted => 404

        let url = format!("{}/missing.bin", server.uri());
        let fetch = ResolvedToolFetch {
            tool_id: "demo".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Chain {
                    candidates: vec![
                        PayloadCandidate::Fetch { urls: vec![url.clone()] },
                        PayloadCandidate::External {
                            stage: ExternalPayloadStage::Generated {
                                tool_id: "demo".to_string(),
                                os: "linux".to_string(),
                                arch: "x86_64".to_string(),
                            },
                        },
                    ],
                },
                expected_size: None,
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };

        let (cache, _cache_dir) = open_tools_cache().await;
        let downloaded = fetch_tool_sources_with_resolver(
            &fetch,
            &cache,
            "tools",
            None,
            &TaskPool::new(),
            Some(&Resolver),
        )
        .await
        .expect("external candidate wins");

        assert_eq!(downloaded.entries[0].bytes.as_ref(), b"generated-payload");
        assert_eq!(downloaded.entries[0].actual_url.as_deref(), Some("generated://demo"));
        assert_eq!(downloaded.cached_count, 0);
        assert!(
            downloaded.warnings.is_empty(),
            "miss is a notice, not a warning: {:?}",
            downloaded.warnings
        );
        assert_eq!(downloaded.notices.len(), 1);
        assert!(
            downloaded.notices[0].contains(&url),
            "notice names failed fetch URL: {}",
            downloaded.notices[0]
        );
        assert!(
            downloaded.notices[0].contains("generated payload"),
            "notice names the generated served source: {}",
            downloaded.notices[0]
        );
        assert!(
            !downloaded.notices[0].contains("unknown source"),
            "notice must not call the source unknown: {}",
            downloaded.notices[0]
        );
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn chain_failure_names_every_stage() {
        use wiremock::MockServer;

        struct Resolver;
        impl PayloadStageResolver for Resolver {
            fn resolve<'a>(
                &'a self,
                stage: &'a ExternalPayloadStage,
            ) -> std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = Result<Option<ExternalPayloadResult>, String>>
                        + Send
                        + 'a,
                >,
            > {
                let name = stage.describe();
                Box::pin(async move { Err(format!("boom: {name}")) })
            }
        }

        let server = MockServer::start().await; // no routes => 404

        let missing = std::path::PathBuf::from("/definitely/missing/mediapm-test-tool.bin");
        let url = format!("{}/missing.bin", server.uri());
        let fetch = ResolvedToolFetch {
            tool_id: "demo".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Chain {
                    candidates: vec![
                        PayloadCandidate::LocalFile { path: missing.clone() },
                        PayloadCandidate::Fetch { urls: vec![url.clone()] },
                        PayloadCandidate::External {
                            stage: ExternalPayloadStage::Generated {
                                tool_id: "demo".to_string(),
                                os: "linux".to_string(),
                                arch: "x86_64".to_string(),
                            },
                        },
                    ],
                },
                expected_size: None,
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };

        let (cache, _cache_dir) = open_tools_cache().await;
        let err = fetch_tool_sources_with_resolver(
            &fetch,
            &cache,
            "tools",
            None,
            &TaskPool::new(),
            Some(&Resolver),
        )
        .await
        .expect_err("all candidates fail");
        let message = err.to_string();
        assert!(message.contains("all payload candidates failed"), "{message}");
        assert!(message.contains(&missing.display().to_string()), "names local: {message}");
        assert!(message.contains(&url), "names fetch url: {message}");
        assert!(message.contains("generated"), "names external stage: {message}");
        assert!(message.contains("boom"), "names resolver error: {message}");
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn chain_preserves_cached_count_and_identity() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        struct CachedResolver;
        impl PayloadStageResolver for CachedResolver {
            fn resolve<'a>(
                &'a self,
                _stage: &'a ExternalPayloadStage,
            ) -> std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = Result<Option<ExternalPayloadResult>, String>>
                        + Send
                        + 'a,
                >,
            > {
                Box::pin(async {
                    Ok(Some(ExternalPayloadResult {
                        bytes: b"cached-payload".to_vec(),
                        actual_url: Some("artifact://demo".to_string()),
                        cached: true,
                    }))
                })
            }
        }

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/tool.bin"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"cached-payload"))
            .expect(1)
            .mount(&server)
            .await;

        let url = format!("{}/tool.bin", server.uri());
        let fetch = ResolvedToolFetch {
            tool_id: "demo".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Chain {
                    candidates: vec![PayloadCandidate::Fetch { urls: vec![url.clone()] }],
                },
                expected_size: None,
                size_hint_bytes: None,
                identity: Some("v1".to_string()),
                layout: ArchiveLayout::none(),
            }],
        };

        let (cache, _cache_dir) = open_tools_cache().await;
        let first =
            fetch_tool_sources_with_resolver(&fetch, &cache, "tools", None, &TaskPool::new(), None)
                .await
                .expect("first fetch");
        assert_eq!(first.cached_count, 0);
        assert_eq!(first.entries[0].bytes.as_ref(), b"cached-payload");

        let second =
            fetch_tool_sources_with_resolver(&fetch, &cache, "tools", None, &TaskPool::new(), None)
                .await
                .expect("second fetch");
        assert_eq!(second.cached_count, 1, "second run should hit cache");
        assert_eq!(second.entries[0].bytes.as_ref(), b"cached-payload");
        let fetch2 = ResolvedToolFetch {
            tool_id: "demo".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Chain {
                    candidates: vec![PayloadCandidate::External {
                        stage: ExternalPayloadStage::Generated {
                            tool_id: "demo".to_string(),
                            os: "linux".to_string(),
                            arch: "x86_64".to_string(),
                        },
                    }],
                },
                expected_size: None,
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };
        let ext = fetch_tool_sources_with_resolver(
            &fetch2,
            &cache,
            "tools",
            None,
            &TaskPool::new(),
            Some(&CachedResolver),
        )
        .await
        .expect("external cached");
        assert_eq!(ext.cached_count, 1);
        assert_eq!(ext.entries[0].bytes.as_ref(), b"cached-payload");
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn chain_without_fetch_url_uses_recorded_version_for_readme() {
        let cas = InMemoryCas::default();
        let downloaded = DownloadedSources {
            tool_id: "demo".to_string(),
            entries: vec![DownloadedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Chain {
                    candidates: vec![
                        PayloadCandidate::LocalFile { path: std::path::PathBuf::from("/tmp/demo") },
                        PayloadCandidate::External {
                            stage: ExternalPayloadStage::Generated {
                                tool_id: "demo".to_string(),
                                os: "linux".to_string(),
                                arch: "x86_64".to_string(),
                            },
                        },
                    ],
                },
                bytes: bytes::Bytes::from_static(b"payload-bytes"),
                expected_size: None,
                actual_url: Some("/tmp/demo".to_string()),
                layout: ArchiveLayout::none(),
            }],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        };

        let result = process_tool_sources_with_recorded_version(
            &downloaded,
            &cas,
            None,
            Some("v9.9.9"),
            &TaskPool::new(),
        )
        .await
        .expect("recorded version should satisfy README provenance");

        let readme_hash = result.content_map.get(PAYLOAD_README_FILE_NAME).expect("readme present");
        let hash: mediapm_cas::Hash = readme_hash.parse().expect("hash");
        let bytes = cas.get(hash).await.expect("readme bytes");
        let text = String::from_utf8(bytes.to_vec()).expect("utf8");
        assert!(text.contains("v9.9.9"), "recorded version rendered: {text}");
        assert!(!text.contains("/tmp/demo"), "no invented URL: {text}");
    }

    /// An OS label shared by two sources (a dual-arch slot) keys its content
    /// map as `{os}/{arch}/…` for both payloads, while a single-source OS
    /// slot keeps the flat `{os}/…` shape. The os-keyed executable path
    /// stays os-keyed: the dual-arch slot records the host-arch payload's
    /// path prefixed with the arch segment (so the `{os}/`-prefixed selector
    /// resolves to the payload's real location), and the non-host entry
    /// records nothing.
    #[tokio::test]
    async fn dual_arch_slot_keys_carry_arch_and_exec_path_resolves_host_arch() {
        let arm_zip = synthetic_zip(&[("ffmpeg", b"arm-payload")]);
        let intel_zip = synthetic_zip(&[("ffmpeg", b"intel-payload")]);
        let win_zip = synthetic_zip(&[("ffmpeg.exe", b"win-payload")]);
        let downloaded = DownloadedSources {
            tool_id: "ffmpeg".to_string(),
            entries: vec![
                DownloadedSource {
                    os: "macos".to_string(),
                    arch: "aarch64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/macos-aarch64.zip".to_string()],
                    },
                    bytes: arm_zip.into(),
                    expected_size: None,
                    actual_url: None,
                    layout: ArchiveLayout::none(),
                },
                DownloadedSource {
                    os: "macos".to_string(),
                    arch: "x86_64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/macos-x86_64.zip".to_string()],
                    },
                    bytes: intel_zip.into(),
                    expected_size: None,
                    actual_url: None,
                    layout: ArchiveLayout::none(),
                },
                DownloadedSource {
                    os: "windows".to_string(),
                    arch: "x86_64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/windows.zip".to_string()],
                    },
                    bytes: win_zip.into(),
                    expected_size: None,
                    actual_url: None,
                    layout: ArchiveLayout::none(),
                },
            ],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        };

        let cas = InMemoryCas::default();
        let result = process_tool_sources(&downloaded, &cas, None, &TaskPool::new())
            .await
            .expect("process dual-arch slot");

        // Both macOS payloads land under arch-segmented keys; the
        // single-source windows slot keeps its flat key. The payload README is
        // not an asset and is filtered out of the asset-key shape.
        let keys: Vec<&str> = result
            .content_map
            .keys()
            .map(String::as_str)
            .filter(|key| *key != PAYLOAD_README_FILE_NAME)
            .collect();
        assert_eq!(
            keys,
            vec!["macos/aarch64/", "macos/x86_64/", "windows/"],
            "dual-arch slot keys carry the arch segment; single-source slots stay flat"
        );

        // os_exec_paths stays os-keyed; the macOS value names the host-arch
        // payload below the arch segment, windows is unchanged.
        assert_eq!(result.os_exec_paths.len(), 2, "one exec path per OS label");
        assert_eq!(
            result.os_exec_paths.get("windows").map(String::as_str),
            Some("ffmpeg.exe"),
            "single-source os slot keeps the unprefixed exec path"
        );
        assert_eq!(
            result.os_exec_paths.get("macos").map(String::as_str),
            Some(format!("{}/ffmpeg", host_arch_label()).as_str()),
            "dual-arch slot resolves the host-arch payload path"
        );
    }

    /// Every container this module can extract is recognized from its header
    /// alone, and a payload carrying no archive magic stays unclassified. The
    /// empty-ZIP end-of-central-directory record is included because a
    /// legitimately empty archive must not read as a binary payload.
    #[test]
    fn infer_archive_format_from_bytes_recognizes_each_container_by_magic() {
        assert_eq!(
            infer_archive_format_from_bytes(&synthetic_zip(&[("a.bin", b"1")])),
            Some(ARCHIVE_ZIP),
            "a ZIP local-file header starts `PK\\x03\\x04`"
        );
        assert_eq!(
            infer_archive_format_from_bytes(&[0x50, 0x4b, 0x05, 0x06]),
            Some(ARCHIVE_ZIP),
            "an empty ZIP is only its end-of-central-directory record"
        );
        assert_eq!(
            infer_archive_format_from_bytes(&synthetic_tar_xz(&[("a.bin", b"1")])),
            Some(ARCHIVE_TAR_XZ),
            "xz payloads start `fd 37 7a 58 5a 00`"
        );
        assert_eq!(
            infer_archive_format_from_bytes(&synthetic_tar_gz(&[("a.bin", b"1")])),
            Some(ARCHIVE_TAR_GZ),
            "gzip payloads start `1f 8b`"
        );
        assert_eq!(
            infer_archive_format_from_bytes(&[0x7f, b'E', b'L', b'F']),
            None,
            "an ELF payload is a binary, not an archive"
        );
        assert_eq!(infer_archive_format_from_bytes(b"<html>error</html>"), None);
        assert_eq!(infer_archive_format_from_bytes(&[]), None);
    }

    /// A source's format and binary filename follow the URL that served it,
    /// not the head of the candidate chain it was resolved from, and bytes
    /// matching a container outrank any URL.
    #[test]
    fn resolve_format_and_filename_prefers_the_served_url() {
        let jellyfin = "https://repo.jellyfin.org/files/ffmpeg/macos/latest-8.x/arm64/jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz";
        let fetch = |urls: Vec<&str>, actual_url: Option<&str>| DownloadedSource {
            os: "macos".to_string(),
            arch: "aarch64".to_string(),
            producer: SourceProducer::Fetch {
                urls: urls.into_iter().map(str::to_string).collect(),
            },
            bytes: bytes::Bytes::new(),
            expected_size: None,
            actual_url: actual_url.map(str::to_string),
            layout: ArchiveLayout::none(),
        };

        let served_candidate = fetch(
            vec![
                "https://ffmpeg.martin-riedl.de/redirect/latest/macos/arm64/snapshot/ffmpeg.zip",
                jellyfin,
            ],
            Some(jellyfin),
        );
        assert_eq!(
            resolve_format_and_filename(&served_candidate, "ffmpeg").0,
            Some(ARCHIVE_TAR_XZ),
            "the served URL names the container that arrived"
        );

        let declared_only = fetch(
            vec!["https://ffmpeg.martin-riedl.de/redirect/latest/macos/arm64/snapshot/ffmpeg.zip"],
            None,
        );
        assert_eq!(
            resolve_format_and_filename(&declared_only, "ffmpeg").0,
            Some(ARCHIVE_ZIP),
            "with no served URL recorded, the first candidate is all there is"
        );

        let mut bytes_decide = fetch(vec!["https://example.com/tool.zip"], None);
        bytes_decide.bytes = synthetic_tar_xz(&[("tool", b"payload")]).into();
        assert_eq!(
            resolve_format_and_filename(&bytes_decide, "tool").0,
            Some(ARCHIVE_TAR_XZ),
            "bytes matching a container outrank a contradicting URL extension"
        );

        let binary = fetch(vec!["https://example.com/tools/tool-bin"], None);
        assert_eq!(
            resolve_format_and_filename(&binary, "tool"),
            (None, "tool-bin".to_string()),
            "a binary payload keys under the basename of the URL that served it"
        );

        let with_query = fetch(vec!["https://example.com/download?file=tool"], None);
        assert_eq!(
            resolve_format_and_filename(&with_query, "tool"),
            (None, "download".to_string()),
            "a query string is not part of the filename, matching how the extension is read"
        );
    }

    /// A source whose candidate chain mixes container formats must be
    /// processed as the format its bytes actually are, not as the format its
    /// first declared candidate advertises. The ffmpeg macOS chain declares a
    /// martin-riedl `.zip` permalink first and a jellyfin `.tar.xz` last, so a
    /// martin-riedl outage legitimately lands xz bytes on a source described by
    /// a `.zip` URL; reading the format off the declared URL opened those bytes
    /// as a ZIP and failed with `ZIP open error: invalid Zip archive: Could not
    /// find EOCD` before any payload was imported. This test fails that way on
    /// the pre-fix code and passes only once the served bytes decide the
    /// format.
    #[tokio::test]
    async fn mixed_format_chain_processes_the_format_its_bytes_are() {
        let arm = synthetic_tar_xz(&[("ffmpeg", b"arm-payload")]);
        let intel = synthetic_tar_xz(&[("ffmpeg", b"intel-payload")]);
        let downloaded = DownloadedSources {
            tool_id: "ffmpeg".to_string(),
            entries: vec![
                DownloadedSource {
                    os: "macos".to_string(),
                    arch: "aarch64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec![
                            "https://ffmpeg.martin-riedl.de/redirect/latest/macos/arm64/snapshot/ffmpeg.zip"
                                .to_string(),
                            "https://repo.jellyfin.org/files/ffmpeg/macos/latest-8.x/arm64/jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz".to_string(),
                        ],
                    },
                    bytes: arm.into(),
                    expected_size: None,
                    actual_url: Some(
                        "https://repo.jellyfin.org/files/ffmpeg/macos/latest-8.x/arm64/jellyfin-ffmpeg_8.1.3-1_portable_macarm64-gpl.tar.xz"
                            .to_string(),
                    ),
                layout: ArchiveLayout::none(),
                },
                DownloadedSource {
                    os: "macos".to_string(),
                    arch: "x86_64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec![
                            "https://ffmpeg.martin-riedl.de/redirect/latest/macos/amd64/snapshot/ffmpeg.zip"
                                .to_string(),
                            "https://repo.jellyfin.org/files/ffmpeg/macos/latest-8.x/x86_64/jellyfin-ffmpeg_8.1.3-1_portable_mac64-gpl.tar.xz".to_string(),
                        ],
                    },
                    bytes: intel.into(),
                    expected_size: None,
                    actual_url: Some(
                        "https://repo.jellyfin.org/files/ffmpeg/macos/latest-8.x/x86_64/jellyfin-ffmpeg_8.1.3-1_portable_mac64-gpl.tar.xz"
                            .to_string(),
                    ),
                layout: ArchiveLayout::none(),
                },
            ],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        };

        let cas = InMemoryCas::default();
        let result = process_tool_sources(&downloaded, &cas, None, &TaskPool::new())
            .await
            .expect("a mixed-format chain must be processed as the format its bytes are");

        let keys: Vec<&str> = result
            .content_map
            .keys()
            .map(String::as_str)
            .filter(|key| *key != PAYLOAD_README_FILE_NAME)
            .collect();
        assert_eq!(
            keys,
            vec!["macos/aarch64/", "macos/x86_64/"],
            "both macOS payloads land under arch-segmented keys"
        );
        for (key, expected) in
            [("macos/aarch64/", b"arm-payload".as_slice()), ("macos/x86_64/", b"intel-payload")]
        {
            let hash = result
                .content_map
                .get(key)
                .unwrap_or_else(|| panic!("content_map must key '{key}'"));
            let hash = hash.parse::<Hash>().expect("content_map hash must be a valid hash string");
            let stored = cas.get(hash).await.expect("the imported payload must be in the CAS");
            // Each arch's content is stored as the repacked archive, so the
            // payload has to be read back out of the entry it was packed into.
            let mut archive = zip::ZipArchive::new(std::io::Cursor::new(stored.as_ref()))
                .expect("each processed source must be stored as a ZIP payload");
            let mut entry = archive.by_name("ffmpeg").expect("the archive must carry the binary");
            let mut payload = Vec::new();
            std::io::Read::read_to_end(&mut entry, &mut payload)
                .expect("the packed binary must be readable");
            assert_eq!(
                payload, expected,
                "'{key}' must hold its own arch's payload, not the other arch's"
            );
        }
        assert_eq!(
            result.os_exec_paths.get("macos").map(String::as_str),
            Some(format!("{}/ffmpeg", host_arch_label()).as_str()),
            "the extracted payload's exec path resolves below the host-arch segment"
        );
    }

    /// The ffmpeg source shape: one ZIP for Windows and three tar.xz payloads
    /// (Linux plus the two macOS arches). Every slot is processed in one call
    /// and merged, so one tool exercises both archive pipelines.
    ///
    /// A pack-entry witness proves the sources really overlap: each pack counts
    /// in and waits for another before it may finish, so a synchronous pack
    /// times out and reports a peak of one. On a one-core host the CPU pool has
    /// one worker and no overlap is possible.
    #[tokio::test]
    async fn ffmpeg_shaped_sources_process_every_slot() {
        let expected = TaskPool::new().cpu_parallelism().min(2);
        let (overlap, _hook) = witness_pack_overlap(expected);
        let windows = synthetic_zip(&[("ffmpeg.exe", b"windows-payload")]);
        let linux = synthetic_tar_xz(&[("ffmpeg", b"linux-payload")]);
        let mac_arm = synthetic_tar_xz(&[("ffmpeg", b"arm-payload")]);
        let mac_intel = synthetic_tar_xz(&[("ffmpeg", b"intel-payload")]);
        let source = |os: &str, arch: &str, url: &str, bytes: Vec<u8>| DownloadedSource {
            os: os.to_string(),
            arch: arch.to_string(),
            producer: SourceProducer::Fetch { urls: vec![url.to_string()] },
            bytes: bytes.into(),
            expected_size: None,
            actual_url: None,
            layout: ArchiveLayout::none(),
        };
        let downloaded = DownloadedSources {
            tool_id: "ffmpeg".to_string(),
            entries: vec![
                source("windows", "x86_64", "https://example.com/ffmpeg-win64.zip", windows),
                source("linux", "x86_64", "https://example.com/ffmpeg-linux64.tar.xz", linux),
                source("macos", "aarch64", "https://example.com/ffmpeg-mac-arm.tar.xz", mac_arm),
                source("macos", "x86_64", "https://example.com/ffmpeg-mac-intel.tar.xz", mac_intel),
            ],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        };

        let cas = InMemoryCas::default();
        let result = process_tool_sources(&downloaded, &cas, None, &TaskPool::new())
            .await
            .expect("every ffmpeg-shaped slot must process");

        let keys: Vec<&str> = result
            .content_map
            .keys()
            .map(String::as_str)
            .filter(|key| *key != PAYLOAD_README_FILE_NAME)
            .collect();
        assert_eq!(
            keys,
            vec!["linux/", "macos/aarch64/", "macos/x86_64/", "windows/"],
            "one content key per OS slot, arch-segmented for the dual-arch macOS slot"
        );
        assert_eq!(result.os_exec_paths.get("windows").map(String::as_str), Some("ffmpeg.exe"));
        assert_eq!(result.os_exec_paths.get("linux").map(String::as_str), Some("ffmpeg"));
        assert_eq!(
            result.os_exec_paths.get("macos").map(String::as_str),
            Some(format!("{}/ffmpeg", host_arch_label()).as_str())
        );
        assert_eq!(overlap.peak(), expected, "archive sources pack at the same time");
    }

    /// An OS label carrying more than one source that ALL share one
    /// architecture is rejected outright: those sources would resolve to
    /// identical flat content-map keys and silently overwrite one another.
    /// The distinct-arch gate refuses them with tool + OS context instead.
    #[tokio::test]
    async fn process_rejects_same_os_same_arch_sources() {
        let zip_a = synthetic_zip(&[("ffmpeg", b"payload-a")]);
        let zip_b = synthetic_zip(&[("ffmpeg", b"payload-b")]);
        let downloaded = DownloadedSources {
            tool_id: "ffmpeg".to_string(),
            entries: vec![
                DownloadedSource {
                    os: "macos".to_string(),
                    arch: "aarch64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/macos-a.zip".to_string()],
                    },
                    bytes: zip_a.into(),
                    expected_size: None,
                    actual_url: None,
                    layout: ArchiveLayout::none(),
                },
                DownloadedSource {
                    os: "macos".to_string(),
                    arch: "aarch64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/macos-b.zip".to_string()],
                    },
                    bytes: zip_b.into(),
                    expected_size: None,
                    actual_url: None,
                    layout: ArchiveLayout::none(),
                },
            ],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        };

        let cas = InMemoryCas::default();
        let error = process_tool_sources(&downloaded, &cas, None, &TaskPool::new())
            .await
            .expect_err("same-arch dupes must fail");
        let message = error.to_string();
        assert!(message.contains("ffmpeg"), "error names the tool: {message}");
        assert!(message.contains("macos"), "error names the OS label: {message}");
        assert!(
            message.contains("architecture"),
            "error explains the distinct-arch requirement: {message}"
        );
    }

    /// A candidate whose downloaded bytes mismatch the endpoint's served
    /// `.sha256` fails and the chain falls through to the next member, whose
    /// bytes win — including when the failing candidate was reached through a
    /// redirect (the cache stays keyed by the candidate that succeeded).
    #[tokio::test]
    async fn sha256_mismatch_fails_over_to_the_next_chain_member() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        // Primary: a permalink that redirects to a versioned download whose
        // bytes mismatch the served checksum.
        Mock::given(method("GET"))
            .and(path("/redirect-a.zip"))
            .respond_with(
                ResponseTemplate::new(302)
                    .insert_header("location", "/dl/1700000000_abc/ffmpeg.zip"),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/dl/1700000000_abc/ffmpeg.zip"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"primary-payload"))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/dl/1700000000_abc/ffmpeg.zip.sha256"))
            .respond_with(ResponseTemplate::new(200).set_body_string(sha256_hex(b"tampered")))
            .mount(&server)
            .await;
        // Fallback: serves bytes with the matching checksum.
        let next_body = b"next-payload";
        Mock::given(method("GET"))
            .and(path("/next.zip"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(next_body.to_vec()))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/next.zip.sha256"))
            .respond_with(ResponseTemplate::new(200).set_body_string(sha256_hex(next_body)))
            .mount(&server)
            .await;

        let primary_url = format!("{}/redirect-a.zip", server.uri());
        let fallback_url = format!("{}/next.zip", server.uri());
        let fetch = ResolvedToolFetch {
            tool_id: "ffmpeg".to_string(),
            sources: vec![ResolvedSource {
                os: "macos".to_string(),
                arch: "aarch64".to_string(),
                producer: SourceProducer::Fetch {
                    urls: vec![primary_url.clone(), fallback_url.clone()],
                },
                expected_size: None,
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };

        let (cache, _cache_dir) = open_tools_cache().await;
        let downloaded = fetch_tool_sources(&fetch, &cache, "tools", None, &TaskPool::new())
            .await
            .expect("chain succeeds");

        assert_eq!(
            &downloaded.entries[0].bytes[..],
            &next_body[..],
            "the checksum-verified fallback member's bytes must win"
        );
        assert_eq!(
            downloaded.entries[0].actual_url.as_deref(),
            Some(fallback_url.as_str()),
            "the fallback candidate is the actual URL"
        );
        assert!(
            cache.lookup_bytes("tools", &fallback_url).await.is_some(),
            "the fallback caches under its own candidate URL"
        );
        assert!(
            cache.lookup_bytes("tools", &primary_url).await.is_none(),
            "a checksum-failed candidate must not be cached"
        );
        cache.shutdown().await;
    }

    /// When every chain member fails — one 404, one checksum mismatch — the
    /// error names every endpoint with its per-candidate cause, so a
    /// multi-endpoint outage is diagnosable from the message alone.
    #[tokio::test]
    async fn chain_exhaustion_names_every_endpoint() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        // First endpoint: plain 404 (no mock — wiremock's default).
        // Second endpoint: serves bytes with a mismatching checksum.
        Mock::given(method("GET"))
            .and(path("/bad-sum.zip"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"payload"))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/bad-sum.zip.sha256"))
            .respond_with(ResponseTemplate::new(200).set_body_string(sha256_hex(b"other")))
            .mount(&server)
            .await;

        let missing_url = format!("{}/missing.zip", server.uri());
        let bad_sum_url = format!("{}/bad-sum.zip", server.uri());
        let fetch = ResolvedToolFetch {
            tool_id: "ffmpeg".to_string(),
            sources: vec![ResolvedSource {
                os: "macos".to_string(),
                arch: "aarch64".to_string(),
                producer: SourceProducer::Fetch {
                    urls: vec![missing_url.clone(), bad_sum_url.clone()],
                },
                expected_size: None,
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };

        let (cache, _cache_dir) = open_tools_cache().await;
        let error = fetch_tool_sources(&fetch, &cache, "tools", None, &TaskPool::new())
            .await
            .expect_err("chain exhausted");

        let message = error.to_string();
        assert!(message.contains("all sources exhausted"), "exhaustion phrasing: {message}");
        assert!(message.contains(&missing_url), "names the 404 endpoint: {message}");
        assert!(message.contains("HTTP 404"), "names the 404 cause: {message}");
        assert!(message.contains(&bad_sum_url), "names the checksum endpoint: {message}");
        assert!(message.contains("sha256 mismatch"), "names the mismatch cause: {message}");
        cache.shutdown().await;
    }

    /// A chain served by a later member is not silent: the failure that
    /// preceded it travels with the bytes — named with the tool, its OS and
    /// arch, the failed candidate with its cause, and the candidate that
    /// served — so the sync layer can report it.
    ///
    /// The counterpart of `chain_exhaustion_names_every_endpoint`: that test
    /// pins the error a total outage produces, this one pins the warning a
    /// *covered* outage produces, which used to be indistinguishable from a
    /// clean first-candidate fetch.
    #[tokio::test]
    async fn a_covered_chain_failure_is_reported_with_the_serving_candidate() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        // First endpoint: plain 404 (no mock — wiremock's default).
        // Second endpoint: the payload; no `.sha256` sibling is mounted, so
        // the "verify when served" probe finds none and accepts the bytes.
        Mock::given(method("GET"))
            .and(path("/next.zip"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"payload"))
            .mount(&server)
            .await;

        let missing_url = format!("{}/missing.zip", server.uri());
        let fallback_url = format!("{}/next.zip", server.uri());
        let fetch = ResolvedToolFetch {
            tool_id: "ffmpeg".to_string(),
            sources: vec![ResolvedSource {
                os: "macos".to_string(),
                arch: "aarch64".to_string(),
                producer: SourceProducer::Fetch {
                    urls: vec![missing_url.clone(), fallback_url.clone()],
                },
                expected_size: None,
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };

        let (cache, _cache_dir) = open_tools_cache().await;
        let downloaded = fetch_tool_sources(&fetch, &cache, "tools", None, &TaskPool::new())
            .await
            .expect("the second candidate serves, so the fetch succeeds");

        assert_eq!(downloaded.entries.len(), 1, "one source, one entry");
        assert_eq!(downloaded.entries[0].bytes.as_ref(), b"payload");
        assert!(
            downloaded.warnings.is_empty(),
            "miss is a notice, not a warning: {:?}",
            downloaded.warnings
        );
        assert_eq!(
            downloaded.notices.len(),
            1,
            "exactly the covered miss is reported as a notice: {:?}",
            downloaded.notices
        );
        let notice = downloaded.notices.first().expect("one notice");
        assert!(
            notice.contains("tool ffmpeg os macos (arch aarch64)"),
            "the notice says which tool, OS and arch: {notice}"
        );
        assert!(notice.contains(&missing_url), "names the failed candidate: {notice}");
        assert!(notice.contains("HTTP 404"), "names that candidate's cause: {notice}");
        assert!(notice.contains("candidate not found"), "states candidate not found: {notice}");
        assert!(
            notice.contains(&fallback_url),
            "names the candidate that served instead: {notice}"
        );
        cache.shutdown().await;
    }

    // ── ArchiveLayout: strip components and executable naming ────────

    /// Runs one source through the processing path with an explicit layout.
    async fn process_with_layout(
        bytes: &[u8],
        format: Option<&str>,
        tool_id: &str,
        filename: &str,
        layout: ArchiveLayout,
    ) -> (Result<ProcessedSource, crate::error::ConductorError>, InMemoryCas) {
        let cas = InMemoryCas::default();
        let item_count = if format.is_some() { 2usize } else { 1usize };
        let mut budget = MultiItemBudget::new();
        for _ in 0..item_count {
            budget.add_item(0);
        }
        let result = process_single_source(
            bytes::Bytes::copy_from_slice(bytes),
            format,
            "linux",
            tool_id,
            filename,
            layout,
            &cas,
            &budget,
            0usize,
            item_count,
            &TaskPool::new(),
            None,
            &Arc::new(Mutex::new(0)),
            item_count as u64,
            &Arc::new(AtomicU64::new(1)),
            &{
                let mut cas_budget = MultiItemBudget::new();
                cas_budget.add_item(u64::MAX);
                cas_budget
            },
            0,
            &Mutex::new(0),
            &AtomicU64::new(1),
            1,
        )
        .await;
        (result, cas)
    }

    /// Unpacks a processed source's payload into sorted `(path, bytes)` entries.
    async fn payload_entries(
        result: &ProcessedSource,
        cas: &InMemoryCas,
    ) -> Vec<(String, Vec<u8>)> {
        use std::io::Read as _;

        let hash = result
            .content_map
            .values()
            .next()
            .expect("one payload entry")
            .parse::<Hash>()
            .expect("content-map hash");
        let bytes = cas.get(hash).await.expect("payload is stored in the CAS");
        let mut archive =
            zip::ZipArchive::new(std::io::Cursor::new(bytes)).expect("payload is a ZIP");
        let mut entries = Vec::new();
        for i in 0..archive.len() {
            let mut entry = archive.by_index(i).expect("payload entry");
            let name = entry.name().expect("payload entry name").to_string();
            let mut content = Vec::new();
            entry.read_to_end(&mut content).expect("read payload entry");
            entries.push((name, content));
        }
        entries.sort();
        entries
    }

    /// Sorted file names inside a processed source's payload.
    async fn payload_names(result: &ProcessedSource, cas: &InMemoryCas) -> Vec<String> {
        payload_entries(result, cas).await.into_iter().map(|(name, _)| name).collect()
    }

    #[tokio::test]
    async fn archive_strip_one_drops_the_single_root_directory() {
        for (format, archive, tool, expected_exec, expected_names) in [
            (
                ARCHIVE_ZIP,
                synthetic_zip(&[
                    ("ffmpeg-8.0/bin/ffmpeg", EXEC_BYTES),
                    ("ffmpeg-8.0/README.txt", b"readme"),
                ]),
                "ffmpeg",
                "bin/ffmpeg",
                vec!["README.txt", "bin/ffmpeg"],
            ),
            (
                ARCHIVE_TAR_GZ,
                synthetic_tar_gz(&[("sd-1.0/bin/sd", EXEC_BYTES), ("sd-1.0/README", b"readme")]),
                "sd",
                "bin/sd",
                vec!["README", "bin/sd"],
            ),
        ] {
            let layout =
                ArchiveLayout { strip_components: 1, executable: ExecutableName::Upstream };
            let (result, cas) = process_with_layout(&archive, Some(format), tool, "", layout).await;
            let result = result.unwrap_or_else(|e| panic!("{format} strip should succeed: {e}"));
            assert_eq!(result.exec_path, expected_exec, "{format} exec path");
            assert_eq!(
                payload_names(&result, &cas).await,
                expected_names.into_iter().map(str::to_owned).collect::<Vec<_>>(),
                "{format} stripped layout"
            );
        }

        let zip = synthetic_zip(&[("ffmpeg-8.0/bin/ffmpeg", EXEC_BYTES)]);
        let (result, _cas) =
            process_with_layout(&zip, Some(ARCHIVE_ZIP), "ffmpeg", "", ArchiveLayout::none()).await;
        assert_eq!(
            result.expect("archive processes").exec_path,
            "ffmpeg-8.0/bin/ffmpeg",
            "strip_zero keeps the root directory"
        );
    }

    #[tokio::test]
    async fn archive_strip_rejects_two_top_level_entries() {
        for (format, archive, tool) in [
            (
                ARCHIVE_ZIP,
                synthetic_zip(&[("a/bin/ffmpeg", EXEC_BYTES), ("b/lib/libx.so", b"lib")]),
                "ffmpeg",
            ),
            (
                ARCHIVE_TAR_GZ,
                synthetic_tar_gz(&[("a/bin/sd", EXEC_BYTES), ("b/lib/libx", b"lib")]),
                "sd",
            ),
        ] {
            let layout =
                ArchiveLayout { strip_components: 1, executable: ExecutableName::Upstream };
            let (result, _cas) =
                process_with_layout(&archive, Some(format), tool, "", layout).await;
            let error =
                result.expect_err(&format!("{format} two roots cannot be stripped")).to_string();
            assert!(error.contains(tool), "{format}: names the tool: {error}");
            assert!(error.contains("top-level"), "{format}: names the guard: {error}");
        }
    }

    #[tokio::test]
    async fn archive_strip_rejects_a_member_shorter_than_the_strip() {
        for (format, archive, tool, member) in [
            (
                ARCHIVE_ZIP,
                synthetic_zip(&[("ffmpeg-8.0/bin/ffmpeg", EXEC_BYTES), ("LICENSE", b"license")]),
                "ffmpeg",
                "LICENSE",
            ),
            (
                ARCHIVE_TAR_GZ,
                synthetic_tar_gz(&[("root/bin/sd", EXEC_BYTES), ("LICENSE", b"license")]),
                "sd",
                "LICENSE",
            ),
        ] {
            let layout =
                ArchiveLayout { strip_components: 1, executable: ExecutableName::Upstream };
            let (result, _cas) =
                process_with_layout(&archive, Some(format), tool, "", layout).await;
            let error = result
                .expect_err(&format!("{format} root member has nothing to strip"))
                .to_string();
            assert!(error.contains(tool), "{format}: names the tool: {error}");
            assert!(error.contains(member), "{format}: names the member: {error}");
        }
    }

    #[tokio::test]
    async fn archive_strip_rejects_members_that_collide() {
        for (format, archive, tool) in [
            (
                ARCHIVE_ZIP,
                synthetic_zip(&[("root/bin/ffmpeg", EXEC_BYTES), ("root//bin/ffmpeg", b"dup")]),
                "ffmpeg",
            ),
            (
                ARCHIVE_TAR_GZ,
                synthetic_tar_gz(&[("root/bin/sd", EXEC_BYTES), ("root//bin/sd", b"dup")]),
                "sd",
            ),
        ] {
            let layout =
                ArchiveLayout { strip_components: 1, executable: ExecutableName::Upstream };
            let (result, _cas) =
                process_with_layout(&archive, Some(format), tool, "", layout).await;
            let error = result
                .expect_err(&format!("{format} should reject collapsing members"))
                .to_string();
            assert!(error.contains(tool), "{format}: names the tool: {error}");
            assert!(error.contains("collapse"), "{format}: names the guard: {error}");
        }
    }

    /// A stripped tar archive keeps only plain files and directories: a link
    /// or a fifo is counted and skipped, never created, so no earlier member
    /// can redirect a later write outside the extraction directory.
    #[tokio::test]
    async fn archive_strip_skips_tar_links_and_special_entries() {
        let tgz = synthetic_tar_gz_members(&[
            SyntheticTarMember {
                name: "root/bin/sd",
                entry_type: tar::EntryType::Regular,
                body: EXEC_BYTES,
                link_target: None,
            },
            SyntheticTarMember {
                name: "root/lib/libx.so",
                entry_type: tar::EntryType::Symlink,
                body: b"",
                link_target: Some("libx.so.1"),
            },
            SyntheticTarMember {
                name: "root/pipe",
                entry_type: tar::EntryType::Fifo,
                body: b"",
                link_target: None,
            },
        ]);
        let layout = ArchiveLayout { strip_components: 1, executable: ExecutableName::Upstream };
        let (result, cas) = process_with_layout(&tgz, Some(ARCHIVE_TAR_GZ), "sd", "", layout).await;
        let result = result.expect("links and special entries are skipped, not fatal");
        assert_eq!(result.exec_path, "bin/sd");
        assert_eq!(result.skipped_archive_entries, 2, "the link and the fifo are both counted");
        assert_eq!(
            payload_names(&result, &cas).await,
            vec!["bin/sd"],
            "the plain file is packed and no link or fifo is"
        );
    }

    /// At strip 0 a tar link is still skipped and counted. Resolving it needs
    /// random access the one-pass stream does not have, and following it is
    /// the unsafe choice, so the skip applies at every strip value.
    #[tokio::test]
    async fn archive_strip_zero_skips_tar_links_and_warns() {
        let tgz = synthetic_tar_gz_members(&[
            SyntheticTarMember {
                name: "bin/sd",
                entry_type: tar::EntryType::Regular,
                body: EXEC_BYTES,
                link_target: None,
            },
            SyntheticTarMember {
                name: "lib/libx.so",
                entry_type: tar::EntryType::Symlink,
                body: b"",
                link_target: Some("libx.so.1"),
            },
            SyntheticTarMember {
                name: "lib/liby.so",
                entry_type: tar::EntryType::Link,
                body: b"",
                link_target: Some("libx.so"),
            },
        ]);
        let downloaded = DownloadedSources {
            tool_id: "sd".to_string(),
            entries: vec![DownloadedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Fetch {
                    urls: vec!["https://example.com/sd-linux.tar.gz".to_string()],
                },
                bytes: tgz.into(),
                expected_size: None,
                actual_url: None,
                layout: ArchiveLayout::none(),
            }],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        };
        let cas = InMemoryCas::default();
        let result = process_tool_sources(&downloaded, &cas, None, &TaskPool::new())
            .await
            .expect("archive processes");

        assert_eq!(
            result.warnings,
            vec!["tool sd: skipped 2 link or special archive entries".to_string()],
            "the symlink and the hardlink are counted and reported"
        );
    }

    /// At strip 0 a skipped link that was the executable is loud, not a silent
    /// fallback to a path that does not exist in the payload.
    #[tokio::test]
    async fn archive_strip_zero_fails_loudly_when_the_executable_is_a_skipped_link() {
        let tgz = synthetic_tar_gz_members(&[
            SyntheticTarMember {
                name: "sd",
                entry_type: tar::EntryType::Symlink,
                body: b"",
                link_target: Some("real-sd"),
            },
            SyntheticTarMember {
                name: "README",
                entry_type: tar::EntryType::Regular,
                body: b"readme",
                link_target: None,
            },
        ]);
        let (result, _cas) =
            process_with_layout(&tgz, Some(ARCHIVE_TAR_GZ), "sd", "", ArchiveLayout::none()).await;
        let error = result.expect_err("a skipped executable link must not resolve silently");
        let error = error.to_string();
        assert!(error.contains("sd"), "names the tool: {error}");
        assert!(error.contains("skipping"), "names the cause: {error}");
    }

    /// The ZIP arm applies the same rule: a Unix symlink entry is counted and
    /// skipped rather than written out as a file holding its target text.
    #[tokio::test]
    async fn archive_strip_skips_zip_symlink_entries() {
        let zip = synthetic_zip_with_symlink(
            &[("root/bin/sd", EXEC_BYTES)],
            "root/lib/libx.so",
            "libx.so.1",
        );
        let layout = ArchiveLayout { strip_components: 1, executable: ExecutableName::Upstream };
        let (result, cas) = process_with_layout(&zip, Some(ARCHIVE_ZIP), "sd", "", layout).await;
        let result = result.expect("a zip symlink is skipped, not fatal");
        assert_eq!(result.exec_path, "bin/sd");
        assert_eq!(result.skipped_archive_entries, 1);
        assert_eq!(payload_names(&result, &cas).await, vec!["bin/sd"], "no link is packed");
    }

    /// Skipping is not silent when it costs the executable: the fallback to
    /// the bare tool id would otherwise record a path that does not exist.
    #[tokio::test]
    async fn archive_strip_fails_loudly_when_the_executable_is_a_skipped_link() {
        let tgz = synthetic_tar_gz_members(&[
            SyntheticTarMember {
                name: "root/sd",
                entry_type: tar::EntryType::Symlink,
                body: b"",
                link_target: Some("real-sd"),
            },
            SyntheticTarMember {
                name: "root/README",
                entry_type: tar::EntryType::Regular,
                body: b"readme",
                link_target: None,
            },
        ]);
        let layout = ArchiveLayout { strip_components: 1, executable: ExecutableName::Upstream };
        let (result, _cas) =
            process_with_layout(&tgz, Some(ARCHIVE_TAR_GZ), "sd", "", layout).await;
        let error = result.expect_err("a skipped executable link must not resolve silently");
        let error = error.to_string();
        assert!(error.contains("sd"), "names the tool: {error}");
        assert!(error.contains("skipping"), "names the cause: {error}");
    }

    /// The process phase attaches one warning per tool, summing every
    /// source's skipped entries, so a multi-source tool cannot repeat it.
    #[tokio::test]
    async fn skipped_archive_entries_become_one_warning_per_tool() {
        let archive = || {
            synthetic_tar_gz_members(&[
                SyntheticTarMember {
                    name: "root/bin/sd",
                    entry_type: tar::EntryType::Regular,
                    body: EXEC_BYTES,
                    link_target: None,
                },
                SyntheticTarMember {
                    name: "root/lib/libx.so",
                    entry_type: tar::EntryType::Symlink,
                    body: b"",
                    link_target: Some("libx.so.1"),
                },
            ])
        };
        let layout = ArchiveLayout { strip_components: 1, executable: ExecutableName::Upstream };
        let downloaded = DownloadedSources {
            tool_id: "sd".to_string(),
            entries: vec![
                DownloadedSource {
                    os: "linux".to_string(),
                    arch: "x86_64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/sd-linux.tar.gz".to_string()],
                    },
                    bytes: archive().into(),
                    expected_size: None,
                    actual_url: None,
                    layout,
                },
                DownloadedSource {
                    os: "macos".to_string(),
                    arch: "aarch64".to_string(),
                    producer: SourceProducer::Fetch {
                        urls: vec!["https://example.com/sd-macos.tar.gz".to_string()],
                    },
                    bytes: archive().into(),
                    expected_size: None,
                    actual_url: None,
                    layout,
                },
            ],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        };
        let cas = InMemoryCas::default();
        let result = process_tool_sources(&downloaded, &cas, None, &TaskPool::new())
            .await
            .expect("archives process");

        assert_eq!(
            result.warnings,
            vec!["tool sd: skipped 2 link or special archive entries".to_string()],
            "one warning per tool names the tool and the summed count"
        );
    }

    /// Zero skipped entries add no warning, so the channel cannot be tripped
    /// by a healthy archive.
    #[tokio::test]
    async fn clean_archive_processing_reports_no_warning() {
        let tgz = synthetic_tar_gz(&[("root/bin/sd", EXEC_BYTES)]);
        let layout = ArchiveLayout { strip_components: 1, executable: ExecutableName::Upstream };
        let downloaded = DownloadedSources {
            tool_id: "sd".to_string(),
            entries: vec![DownloadedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Fetch {
                    urls: vec!["https://example.com/sd-linux.tar.gz".to_string()],
                },
                bytes: tgz.into(),
                expected_size: None,
                actual_url: None,
                layout,
            }],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        };
        let cas = InMemoryCas::default();
        let result = process_tool_sources(&downloaded, &cas, None, &TaskPool::new())
            .await
            .expect("archive processes");
        assert!(result.warnings.is_empty(), "zero skipped entries add no warning");
    }

    #[tokio::test]
    async fn binary_canonical_name_renames_the_download_to_the_tool_id() {
        let cas = InMemoryCas::default();
        let mut budget = MultiItemBudget::new();
        budget.add_item(0);
        let layout = ArchiveLayout { strip_components: 0, executable: ExecutableName::Canonical };
        let result = process_single_source(
            bytes::Bytes::from_static(b"yt-dlp-binary"),
            None,
            "macos",
            "yt-dlp",
            "yt-dlp_macos",
            layout,
            &cas,
            &budget,
            0usize,
            1usize,
            &TaskPool::new(),
            None,
            &Arc::new(Mutex::new(0)),
            1u64,
            &Arc::new(AtomicU64::new(1)),
            &{
                let mut cas_budget = MultiItemBudget::new();
                cas_budget.add_item(u64::MAX);
                cas_budget
            },
            0,
            &Mutex::new(0),
            &AtomicU64::new(1),
            1,
        )
        .await
        .expect("binary processes");
        assert_eq!(result.exec_path, "yt-dlp", "exec path is the tool id");
        let key = result.content_map.keys().next().expect("one key").clone();
        assert_eq!(key, "macos/yt-dlp", "the map key is the on-disk relative path");
        let hash =
            result.content_map.get(&key).expect("key present").parse::<Hash>().expect("valid hash");
        assert_eq!(cas.get(hash).await.expect("stored").as_ref(), b"yt-dlp-binary");
    }

    #[tokio::test]
    async fn binary_upstream_name_keeps_the_url_basename() {
        let (result, _cas) =
            process_with_layout(b"bin", None, "yt-dlp", "yt-dlp_macos", ArchiveLayout::none())
                .await;
        let result = result.expect("binary processes");
        assert_eq!(result.exec_path, "yt-dlp_macos");
        assert!(result.content_map.contains_key("linux/yt-dlp_macos"));
    }

    /// A directory entry and a file entry at the same stripped path are not a
    /// collision: the directory adds no path of its own.
    #[test]
    fn strip_does_not_flag_a_directory_and_a_file_at_the_same_path() {
        let members = vec![
            (std::path::PathBuf::from("root/bin"), true),
            (std::path::PathBuf::from("root/bin"), false),
        ];
        let planned = plan_stripped_paths(&members, 1, "sd").expect("not a collision");
        assert_eq!(
            planned,
            vec![Some(std::path::PathBuf::from("bin")), Some(std::path::PathBuf::from("bin"))]
        );
    }

    /// Stripping zero components still normalizes `.` away, so the payload
    /// path is the canonical one.
    #[test]
    fn strip_zero_normalizes_member_paths() {
        let members = vec![(std::path::PathBuf::from("./bin/./tool"), false)];
        let planned = plan_stripped_paths(&members, 0, "sd").expect("one member plans");
        assert_eq!(planned, vec![Some(std::path::PathBuf::from("bin/tool"))]);
    }

    /// Two members that normalize to one path are a collision even with no
    /// stripping, so they cannot become duplicate payload entries.
    #[test]
    fn strip_zero_rejects_two_members_normalizing_to_one_path() {
        let members = vec![
            (std::path::PathBuf::from("bin/tool"), false),
            (std::path::PathBuf::from("./bin/./tool"), false),
        ];
        let error = plan_stripped_paths(&members, 0, "sd")
            .expect_err("normalized duplicates must be rejected")
            .to_string();
        assert!(error.contains("sd"), "names the tool: {error}");
        assert!(error.contains("collapse"), "names the guard: {error}");
    }

    /// The conductor's pinned sd provider preserves the published layout; the
    /// mediapm-level table cannot see this module because it is crate-private.
    #[test]
    fn conductor_sd_provider_keeps_the_published_layout() {
        let fetch = sd::sources();
        for source in &fetch.sources {
            assert_eq!(source.layout, ArchiveLayout::none(), "sd source for {}", source.os);
        }
    }

    /// Builds a tar.gz holding one directory member followed by files.
    fn synthetic_tar_gz_with_directory(directory: &str, files: &[(&str, &[u8])]) -> Vec<u8> {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        let encoder = GzEncoder::new(Vec::new(), Compression::fast());
        let mut tar = tar::Builder::new(encoder);
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(tar::EntryType::Directory);
        header.set_path(directory).unwrap();
        header.set_size(0);
        header.set_mode(0o755);
        header.set_cksum();
        tar.append(&header, &[][..]).unwrap();
        for (name, content) in files {
            let mut header = tar::Header::new_gnu();
            header.set_path(name).unwrap();
            header.set_size(content.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            tar.append(&header, *content).unwrap();
        }
        let encoder = tar.into_inner().unwrap();
        encoder.finish().unwrap()
    }

    #[tokio::test]
    async fn archive_strip_extracts_a_tar_directory_entry_and_its_children() {
        let tgz = synthetic_tar_gz_with_directory("sd-1.0/bin/", &[("sd-1.0/bin/sd", EXEC_BYTES)]);
        let layout = ArchiveLayout { strip_components: 1, executable: ExecutableName::Upstream };
        let (result, cas) = process_with_layout(&tgz, Some(ARCHIVE_TAR_GZ), "sd", "", layout).await;
        let result = result.expect("directory and child extract");
        assert_eq!(result.exec_path, "bin/sd");
        assert_eq!(
            payload_names(&result, &cas).await,
            vec!["bin/sd"],
            "the directory member is implied by its child"
        );
    }

    // ── payload README ───────────────────────────────────────────────

    /// Three sources across two OS labels (macOS is a dual-arch slot), each
    /// served by a distinct URL, listed out of platform order on purpose so
    /// the README's ordering is proved to come from the platform matrix and
    /// the path, not from the input order.
    fn readme_fixture() -> DownloadedSources {
        let source = |os: &str, arch: &str, url: &str, member: &[u8]| DownloadedSource {
            os: os.to_string(),
            arch: arch.to_string(),
            producer: SourceProducer::Fetch { urls: vec![url.to_string()] },
            bytes: synthetic_zip(&[("ffmpeg", member)]).into(),
            expected_size: None,
            actual_url: Some(url.to_string()),
            layout: ArchiveLayout::none(),
        };
        DownloadedSources {
            tool_id: "ffmpeg".to_string(),
            entries: vec![
                source("macos", "x86_64", "https://example.com/macos-x86_64.zip", b"intel"),
                source("linux", "x86_64", "https://example.com/linux.zip", b"linux"),
                source("macos", "aarch64", "https://example.com/macos-aarch64.zip", b"arm"),
            ],
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        }
    }

    /// Reads the README back out of the CAS through its content-map entry.
    async fn readme_text(result: &ProvisionResult, cas: &InMemoryCas) -> String {
        let hash = result
            .content_map
            .get("README.md")
            .expect("README.md is recorded in the content map")
            .parse::<Hash>()
            .expect("the README content-map entry is a valid hash");
        let bytes = cas.get(hash).await.expect("the README is stored in the CAS");
        String::from_utf8(bytes.to_vec()).expect("the README is UTF-8")
    }

    #[tokio::test]
    async fn payload_readme_lists_every_asset_at_the_payload_root() {
        let cas = InMemoryCas::default();
        let result = process_tool_sources(&readme_fixture(), &cas, None, &TaskPool::new())
            .await
            .expect("the fixture processes");

        let mut rows = Vec::new();
        for (key, url) in [
            ("linux/", "https://example.com/linux.zip"),
            ("macos/aarch64/", "https://example.com/macos-aarch64.zip"),
            ("macos/x86_64/", "https://example.com/macos-x86_64.zip"),
        ] {
            let hash = result
                .content_map
                .get(key)
                .unwrap_or_else(|| panic!("content_map must key '{key}'"))
                .parse::<Hash>()
                .expect("valid hash");
            let stored = cas.get(hash).await.expect("the asset is stored in the CAS");
            rows.push(format!("| {key} | {} | {url} |", sha256_hex(&stored)));
        }
        let expected = format!(
            "# mediapm tool payload: ffmpeg\n\n## assets\n\n\
             | path | sha256 | source |\n| --- | --- | --- |\n{}\n\n\
             ## provenance\n\n\
             provisioned by `mediapm tool sync` from the sources above; a warm sync may\n\
             serve these bytes from the content cache instead of fetching them. the source\n\
             column names each source's first declared candidate, not necessarily the\n\
             candidate that served it. each hash is the\n\
             SHA-256 of the stored payload entry: a `{{os}}/` row is the packed archive mediapm\n\
             materializes, not a file on disk, so this table is not directly consumable by\n\
             `sha256sum -c`. the content map itself addresses entries by BLAKE3.\n\n\
             ## contents\n\n\
             managed by mediapm. editing this file changes the payload content map.\n",
            rows.join("\n")
        );
        assert_eq!(readme_text(&result, &cas).await, expected);
        assert!(
            result.content_map.contains_key("README.md"),
            "the README is a payload-root content-map entry: {:?}",
            result.content_map.keys().collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn payload_readme_is_deterministic_and_sanitized() {
        let cas = InMemoryCas::default();
        let downloaded = readme_fixture();
        let first = process_tool_sources(&downloaded, &cas, None, &TaskPool::new())
            .await
            .expect("first process succeeds");
        let second = process_tool_sources(&downloaded, &cas, None, &TaskPool::new())
            .await
            .expect("second process succeeds");
        let text = readme_text(&first, &cas).await;
        assert_eq!(
            text,
            readme_text(&second, &cas).await,
            "the README bytes are a pure function of the payload"
        );
        assert_eq!(first.content_map, second.content_map, "the content map does not churn");
        assert_eq!(first.os_exec_paths, second.os_exec_paths, "no executable path churns");

        let absolute_path = regex::Regex::new(r"(^|[\s|(])(/[A-Za-z]|[A-Za-z]:\\)").unwrap();
        for line in text.lines() {
            assert!(!absolute_path.is_match(line), "absolute path leaked into {line:?}");
        }
        // Any date-like or epoch-like run in a row's provenance cell: a
        // timestamp is the classic way a "deterministic" file stops being
        // deterministic. Only the provenance cell is checked: a recorded
        // canonical version may itself embed a build date (ffmpeg's autobuild
        // version does) and is still deterministic, which
        // `payload_readme_prints_the_recorded_version_when_given` pins.
        for line in text.lines().filter(|line| line.starts_with("| ")) {
            let provenance = line.trim_end_matches('|').rsplit(" | ").next().unwrap_or(line);
            for pattern in
                [r"\b\d{4}[-/]\d{2}[-/]\d{2}\b", r"\b\d{2}:\d{2}(:\d{2})?\b", r"\b\d{10}\b"]
            {
                let date_like = regex::Regex::new(pattern).unwrap();
                assert!(
                    !date_like.is_match(provenance),
                    "date-like text ({pattern}) leaked into the README provenance: {line}"
                );
            }
        }
    }

    #[tokio::test]
    async fn payload_readme_is_absent_for_a_source_less_tool() {
        let cas = InMemoryCas::default();
        let downloaded = DownloadedSources {
            tool_id: "echo".to_string(),
            entries: Vec::new(),
            cached_count: 0,
            notices: Vec::new(),
            warnings: Vec::new(),
        };
        let result = process_tool_sources(&downloaded, &cas, None, &TaskPool::new())
            .await
            .expect("no sources processes");
        assert!(result.content_map.is_empty(), "no assets, no README: {:?}", result.content_map);
        assert!(result.os_exec_paths.is_empty());
    }

    /// When the caller already recorded the tool's canonical version, the
    /// README prints that version in every row instead of a declared candidate
    /// that may not have served the bytes. The sync records the same value in
    /// `state.json`, so the two cannot disagree.
    #[tokio::test]
    async fn payload_readme_prints_the_recorded_version_when_given() {
        let cas = InMemoryCas::default();
        let version = "autobuild-2026-12-13-12-49+1797088830_N-129895-g2e35c08f41";

        let result = process_tool_sources_with_recorded_version(
            &readme_fixture(),
            &cas,
            None,
            Some(version),
            &TaskPool::new(),
        )
        .await
        .expect("the fixture processes");

        let readme = readme_text(&result, &cas).await;
        assert!(
            readme.contains("| path | sha256 | version |"),
            "the column is a version: {readme}"
        );
        let rows: Vec<&str> = readme
            .lines()
            .filter(|line| line.starts_with("| "))
            .filter(|line| !line.starts_with("| path ") && !line.starts_with("| ---"))
            .collect();
        assert_eq!(rows.len(), 3, "one row per asset: {readme}");
        for row in rows {
            assert!(row.ends_with(&format!("| {version} |")), "row names the version: {row}");
        }
        assert!(
            !readme.contains("https://example.com"),
            "the declared candidate is replaced, not repeated: {readme}"
        );
    }

    /// Cold and warm syncs must agree on the README: a network fetch records
    /// the post-redirect URL as `actual_url`, a cache hit records the URL it
    /// was looked up under, so using `actual_url` would change the README (and
    /// the payload identity) between the first and second sync.
    #[tokio::test]
    async fn payload_readme_source_is_identical_cold_and_warm() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let payload = synthetic_zip(&[("ffmpeg", EXEC_BYTES)]);
        Mock::given(method("GET"))
            .and(path("/redirect.zip"))
            .respond_with(
                ResponseTemplate::new(302)
                    .insert_header("location", "/dl/1700000000_abc/ffmpeg.zip"),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/dl/1700000000_abc/ffmpeg.zip"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(payload))
            .mount(&server)
            .await;

        let requested = format!("{}/redirect.zip", server.uri());
        let fetch = ResolvedToolFetch {
            tool_id: "ffmpeg".to_string(),
            sources: vec![ResolvedSource {
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                producer: SourceProducer::Fetch { urls: vec![requested.clone()] },
                expected_size: None,
                size_hint_bytes: None,
                identity: None,
                layout: ArchiveLayout::none(),
            }],
        };
        let (cache, _cache_dir) = open_tools_cache().await;
        let cas = InMemoryCas::default();

        let cold = fetch_tool_sources(&fetch, &cache, "tools", None, &TaskPool::new())
            .await
            .expect("cold fetch");
        assert_ne!(
            cold.entries[0].actual_url.as_deref(),
            Some(requested.as_str()),
            "the cold fetch records the redirect target"
        );
        let cold = process_tool_sources(&cold, &cas, None, &TaskPool::new())
            .await
            .expect("cold payload processes");

        let warm = fetch_tool_sources(&fetch, &cache, "tools", None, &TaskPool::new())
            .await
            .expect("warm fetch");
        assert_eq!(warm.cached_count, 1, "the second fetch is served from cache");
        assert_eq!(
            warm.entries[0].actual_url.as_deref(),
            Some(requested.as_str()),
            "a cache hit reports the requested URL"
        );
        let warm = process_tool_sources(&warm, &cas, None, &TaskPool::new())
            .await
            .expect("warm payload processes");

        let cold_readme = readme_text(&cold, &cas).await;
        assert_eq!(
            cold_readme,
            readme_text(&warm, &cas).await,
            "cold and warm syncs must produce identical README bytes"
        );
        assert!(
            cold_readme.contains(&format!("| {requested} |")),
            "the declared source is recorded: {cold_readme}"
        );
        cache.shutdown().await;
    }

    #[test]
    fn declared_source_url_drops_userinfo_query_and_fragment() {
        let sanitized =
            DeclaredSourceUrl::parse("https://user:secret@example.com:8443/a/b?token=abc#frag")
                .expect("a hosted URL parses");
        assert_eq!(sanitized.as_str(), "https://example.com:8443/a/b");
        assert_eq!(DeclaredSourceUrl::parse("not a url"), None, "no host, no URL");
    }

    #[test]
    fn payload_readme_escapes_table_cells() {
        let assets = BTreeMap::from([(
            "linux/a|b\nc".to_string(),
            PayloadAsset {
                sha256: "00".to_string(),
                source: Some(DeclaredSourceUrl("https://example.com/a|b".to_string())),
            },
        )]);
        let readme = render_payload_readme("t", &ordered_readme_rows(&assets, None));
        assert!(
            readme.contains("| linux/a\\|b c | 00 | https://example.com/a\\|b |"),
            "pipes and newlines cannot break the table: {readme}"
        );
    }
}

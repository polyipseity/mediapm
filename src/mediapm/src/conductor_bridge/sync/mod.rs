//! Tool-reconciliation coordinator.
//!
//! This module orchestrates the full tool-sync lifecycle:
//! 1. Ensure conductor documents exist (generated + state)
//! 2. Load the generated document
//! 3. Fetch desired tool payloads, import to CAS, build content maps
//! 4. Build proper `ToolSpec` + `ToolRuntime` for each tool
//! 5. Apply lifecycle transitions (tag updates, stale entries)
//! 6. Write generated runtime env file
//! 7. Save the generated document
pub(crate) mod deployments;
pub(crate) mod external_data;
pub(crate) mod lifecycle;
mod live_tools;
mod pool;
pub(crate) mod provision;

pub use deployments::ToolDeployments;
use live_tools::live_tool_specs;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use mediapm_cas::{CasApi, FileSystemCas, Hash};
use mediapm_conductor::cache::Cache;
#[cfg(test)]
use mediapm_conductor::cache::CacheDomainConfig;
use mediapm_conductor::cache_user_level::TOOL_METADATA_DOMAIN;
use mediapm_conductor::config::ExternalDataEntry;
#[cfg(test)]
use mediapm_conductor::config::PlatformInheritedEnvVars;
use mediapm_conductor::provision::{RetainEvent, retain_only_tool_dirs_with_progress};
use mediapm_conductor::runtime_env::write_generated_dotenv;
use mediapm_conductor::state::OutputSaveMode;
use mediapm_conductor::tools::PAYLOAD_README_FILE_NAME;
use mediapm_conductor::tools::payload_readme::{
    PayloadReadmeProvenance, PayloadReadmeRow, render_payload_readme,
};
use mediapm_conductor::tools::provider::{ConfigVersionSpec, VersionSpec};
use mediapm_conductor::tools::spec::spec_matches_entry;
use mediapm_conductor::{
    ConfigPayloadStaging, NickelDocument, PayloadStaging, TaskPool, ToolRuntime, ToolSpec,
};
use mediapm_platforms::{PLATFORMS, Platform};
use mediapm_utils::progress::PrefixComponents;

use crate::config::ToolRecheck;
use crate::global::CacheTtls;
use crate::tools::dependency::DependencyTypes;

use crate::conductor_bridge::documents::{
    ensure_conductor_user_document, load_conductor_generated_document,
    load_conductor_user_document, register_missing_builtin_tools,
    save_conductor_generated_document,
};
use crate::conductor_bridge::runtime_storage::conductor_config_base_dir;
use crate::conductor_bridge::sync::lifecycle::is_builtin_source_ingest_requirement;
use crate::conductor_bridge::sync::provision::{
    FetchedToolPayload, PreResolveOutcome, fetch_and_import_tool_payload, fill_resolve_bar,
    finish_skipped_resolve_bar,
};

use crate::conductor_bridge::tool_runtime::{build_tool_spec, resolve_ffmpeg_slot_limits};
use crate::config::ToolRequirement;
use crate::config::{MediaPmState, MediaRuntimeStorage, ToolRegistryEntry};
use crate::error::MediaPmError;
use crate::output::{ProgressBarApi, ProgressScreenApi};
use crate::paths::MediaPmPaths;
use crate::source_metadata::resolve_conductor_cas_root;
use crate::sync_report::PhaseDeadline;
use crate::tools::downloader::ToolDownloadCache;
use crate::tools::provider::{self, GitHubAuth};

/// Environment hook standing in for the running executable's directory.
///
/// The resolver looks for the payload set under `libexec/mediapm/` there, the
/// same shape an installation has. A caller that sets
/// [`MediaRuntimeStorage::self_binary_dir_override`] wins over it; the running
/// executable's own directory is the fallback.
///
/// [`MediaRuntimeStorage::self_binary_dir_override`]: crate::config::MediaRuntimeStorage::self_binary_dir_override
const SELF_BINARY_DIR_ENV: &str = "MEDIAPM_SELF_BINARY_DIR";

/// The provisioning phase in which a managed-tool failure occurred.
///
/// Rendered lowercase (`resolve`/`fetch`/`process`) in the fail-fast sync
/// error so the message names the exact pipeline stage that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProvisionPhase {
    /// Metadata/source resolution (`resolve_tool_fetch`).
    Resolve,
    /// Payload download (`fetch_tool_sources`).
    Fetch,
    /// Archive extraction / CAS import (`process_tool_sources`).
    Process,
}

impl std::fmt::Display for ProvisionPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Resolve => "resolve",
            Self::Fetch => "fetch",
            Self::Process => "process",
        })
    }
}

/// A managed-tool provisioning failure: the phase it failed in and the
/// underlying cause. [`provision_entry`] returns this instead of an
/// [`EntryOutcome`] so the coordinator can abort the whole sync (fail fast)
/// with the real cause rather than recording a misleading warning. The failing
/// tool is identified by the pool job's index (the coordinator maps it back to
/// its [`ProvisionEntry`]), so the failure itself need not duplicate it.
#[derive(Debug)]
pub(crate) struct ProvisionFailure {
    /// The phase the failure occurred in.
    pub(crate) phase: ProvisionPhase,
    /// The underlying cause.
    pub(crate) source: MediaPmError,
}

/// Outcome of provisioning a single entry (resolve + fetch + I/O).
///
/// Carries all computed data so `apply_entry_outcome` can perform state
/// mutations without any async operations.
#[derive(Debug)]
enum EntryOutcome {
    /// First-skip: the recheck policy permits reuse and the record matches.
    Skipped {
        /// Generated-doc key for the active tool spec.
        key: String,
        /// Tool record for `managed_tools` registration.
        tool_record: Box<ToolRegistryEntry>,
    },
    /// Resolved but skipped: composite canonical version already provisioned.
    SkippedAfterResolve {
        /// Generated-doc key for the active tool spec.
        key: String,
        /// Backfill entry for resolved-field population.
        backfill: ToolRegistryEntry,
        /// Tool record for `managed_tools` registration.
        ///
        /// Boxed so this variant does not dominate the enum's size: both this
        /// and `backfill` are full records of the same type, so boxing either
        /// one clears `clippy::large_enum_variant`. The indirection is uniform
        /// (one allocation per successful skip) and the enum is private.
        tool_record: Box<ToolRegistryEntry>,
    },
    /// Resolved and fetched with payload.
    Fetched {
        /// Tool identifier.
        tool_id: String,
        /// The fetched payload (`content_map` already inlined with direct
        /// same-step dep payloads by `provision_entry`).
        payload: FetchedToolPayload,
    },
    /// Resolved and fetched with no payload (a builtin, or a tool with no sources).
    FetchedNone {
        /// Tool identifier.
        tool_id: String,
        /// Whether this is a builtin source-ingest tool. A builtin is
        /// registered by [`register_missing_builtin_tools`], so this arm never
        /// writes the bare-id spec for one.
        is_builtin_code: bool,
        /// Composite canonical version (bare + same-step dep segments),
        /// computed in `provision_entry` from the gated dep versions so the
        /// apply pass never re-derives it from live state.
        canonical_version: String,
        /// Resolved upstream tag from provider metadata.
        resolved_tag: Option<String>,
        /// Resolved upstream version from provider metadata.
        resolved_version: Option<String>,
        /// Resolved upstream VCS hash from provider metadata.
        resolved_vcs_hash: Option<String>,
    },
}

/// Decides whether a recorded deployment may stand in for a resolution.
///
/// `Always` never reuses; `Never` reuses any matching record; a numeric interval
/// reuses a record younger than it. Matching means what the skip path already
/// requires: the newest record for the id, the content map the active spec names,
/// and a payload the workspace still holds.
fn recheck_permits_reuse(recheck: ToolRecheck, deployed_at: mediapm_utils::Timestamp) -> bool {
    match recheck {
        ToolRecheck::Always => false,
        ToolRecheck::Never => true,
        ToolRecheck::AfterSeconds(seconds) => {
            let age = mediapm_utils::Timestamp::now()
                .as_unix_secs()
                .saturating_sub(deployed_at.as_unix_secs());
            age < seconds
        }
    }
}

/// A resolved self-binary source for one platform.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ResolvedSelfBinary {
    /// The platform this binary targets.
    platform: Platform,
    /// Filesystem path to the binary bytes.
    source_path: std::path::PathBuf,
}

/// The cargo profile a build runs as, as far as self-binary candidate
/// selection cares.
///
/// Only a debug build consults the development candidate under `target/`; a
/// release build must never resolve a payload from a directory that exists
/// only on a developer's machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BuildProfile {
    Debug,
    Release,
}

impl BuildProfile {
    /// The profile this binary was compiled as.
    fn current() -> Self {
        if cfg!(debug_assertions) { Self::Debug } else { Self::Release }
    }
}

/// Returns the Cargo profile name implied by `current_exe()`, when it sits
/// under a `target/` directory (`.../target/<triple?>/<profile>/...`).
///
/// The profile is the path component immediately under `target/` when the
/// binary is at `target/<profile>/name`, or the component under the triple
/// when at `target/<triple>/<profile>/name`. Returns `None` when the exe is
/// not under a `target/` directory.
fn target_profile_from_exe(exe: &Path) -> Option<String> {
    let components: Vec<_> = exe.components().collect();
    let target_pos =
        components.iter().rposition(|c| c.as_os_str() == std::ffi::OsStr::new("target"))?;
    // components[target_pos] == "target"; profile is either target_pos+1
    // (target/debug/mediapm) or target_pos+2 (target/<triple>/debug/mediapm).
    let after = components.get(target_pos + 1)?.as_os_str().to_string_lossy().to_string();
    // If the component after target looks like a known profile, use it.
    if matches!(after.as_str(), "debug" | "release") {
        return Some(after);
    }
    // Otherwise assume it's a target triple and look one deeper.
    let after2 = components.get(target_pos + 2)?.as_os_str().to_string_lossy().to_string();
    if matches!(after2.as_str(), "debug" | "release") {
        return Some(after2);
    }
    // Custom profile under a target triple: target/<triple>/<custom-profile>/...
    // (`after` is the triple, `after2` is the profile). Only when another path
    // component follows `after2` (the binary name) do we treat this as the
    // triple/profile layout; otherwise keep the direct `target/<profile>/...`
    // fallback below.
    if !after2.is_empty() && components.get(target_pos + 3).is_some() {
        return Some(after2);
    }
    // Fall back: treat the component after target as the profile name (custom
    // profiles like `release-lto` are also valid directory names).
    if after.is_empty() { None } else { Some(after) }
}

/// Returns the `target/` directory containing `current_exe()`, if any.
///
/// Used with [`target_profile_from_exe`] to place the development candidate.
fn target_dir_from_exe(exe: &Path) -> Option<std::path::PathBuf> {
    let components: Vec<_> = exe.components().collect();
    let target_pos =
        components.iter().rposition(|c| c.as_os_str() == std::ffi::OsStr::new("target"))?;
    let mut path = std::path::PathBuf::new();
    for c in &components[..=target_pos] {
        path.push(c.as_os_str());
    }
    Some(path)
}

/// The directory holding the installed self-binary payload set:
/// `<exe-dir>/libexec/mediapm/`.
///
/// FHS reserves `libexec/<app>/` for programs another program runs, which is
/// exactly what this payload set is, so the per-platform binaries sit one
/// directory below the executable instead of beside it.
fn installed_self_binary_dir(current_exe: &Path) -> std::path::PathBuf {
    current_exe.parent().unwrap_or_else(|| Path::new(".")).join("libexec").join("mediapm")
}

/// The production candidate: `<exe-dir>/libexec/mediapm/<release-name>`.
fn installed_self_binary_path(platform: Platform, current_exe: &Path) -> std::path::PathBuf {
    installed_self_binary_dir(current_exe).join(platform.release_name())
}

/// The development-only candidate: `target/<triple>/<profile>/mediapm[.exe]`.
///
/// Consulted only by a debug build (see [`BuildProfile`]). It is a convenience
/// for a source checkout, never a production source: a release build must not
/// depend on a cargo target directory that exists only on a developer's
/// machine.
fn development_self_binary_path(platform: Platform, current_exe: &Path) -> std::path::PathBuf {
    let profile = target_profile_from_exe(current_exe).unwrap_or_else(|| "release".to_string());
    target_dir_from_exe(current_exe)
        .unwrap_or_else(|| std::path::PathBuf::from("target"))
        .join(platform.target_triple)
        .join(profile)
        .join(format!("mediapm{}", platform.exe_suffix))
}

/// Candidate paths in resolution order for a build of `profile`.
///
/// The second entry is `Some` only for [`BuildProfile::Debug`], so a release
/// build never resolves a payload from `target/`. Taking the profile as an
/// argument keeps both arms executable in any test build.
fn self_binary_candidates_for(
    platform: Platform,
    current_exe: &Path,
    profile: BuildProfile,
) -> (std::path::PathBuf, Option<std::path::PathBuf>) {
    let installed = installed_self_binary_path(platform, current_exe);
    let development = match profile {
        BuildProfile::Debug => Some(development_self_binary_path(platform, current_exe)),
        BuildProfile::Release => None,
    };
    (installed, development)
}

/// Candidate paths in resolution order for this build.
fn self_binary_candidates(
    platform: Platform,
    current_exe: &Path,
) -> (std::path::PathBuf, Option<std::path::PathBuf>) {
    self_binary_candidates_for(platform, current_exe, BuildProfile::current())
}

/// The hard error for a platform with no payload on disk.
///
/// A release build names exactly one production path. A debug build also names
/// the development target candidate in one sentence, marked development-only:
/// it is never a production source.
fn missing_self_binary_message(
    platform: Platform,
    installed: &Path,
    development: Option<&Path>,
) -> String {
    let development = development.map_or_else(String::new, |path| {
        format!(
            " and development-only '{}' (a debug build consults it; never production)",
            path.display()
        )
    });
    format!(
        "self-binary payload for {os}/{arch} is missing: looked for installed '{installed}'{development}; build it with `{command}`",
        os = platform.os,
        arch = platform.arch,
        installed = installed.display(),
        command = platform.build_command(),
    )
}

/// Resolves the mediapm executable for one platform (D12).
///
/// Discovery order per platform:
/// 1. installed layout (production) — `<exe-dir>/libexec/mediapm/` named
///    `mediapm-<os>-<arch>[.exe]`;
/// 2. development layout (consulted by debug builds only) —
///    `target/<triple>/<profile>/mediapm[.exe]`, where `<profile>` comes from
///    the running binary's own path when it sits under `target/`, else
///    `release`. A release build never consults this candidate; it is never
///    production.
///
/// A missing platform is a hard error naming every candidate the build
/// consulted and the exact build command.
fn resolve_self_binary_for_platform(
    platform: Platform,
    current_exe: &Path,
) -> Result<ResolvedSelfBinary, ProvisionFailure> {
    let (installed, development) = self_binary_candidates(platform, current_exe);

    for candidate in std::iter::once(&installed).chain(development.iter()) {
        if candidate.is_file() {
            return Ok(ResolvedSelfBinary { platform, source_path: candidate.clone() });
        }
    }

    Err(ProvisionFailure {
        phase: ProvisionPhase::Fetch,
        source: MediaPmError::Workflow(missing_self_binary_message(
            platform,
            &installed,
            development.as_deref(),
        )),
    })
}

/// Resolves self-binary payloads for all supported platforms (D12/R79).
///
/// Returns one [`ResolvedSelfBinary`] per matrix entry, in matrix order. The
/// same table is the single source of truth for both `content_map` keys and
/// `os_exec_paths` (R79).
fn resolve_self_binary_platforms(
    current_exe: &Path,
) -> Result<Vec<ResolvedSelfBinary>, ProvisionFailure> {
    PLATFORMS
        .into_iter()
        .map(|platform| resolve_self_binary_for_platform(platform, current_exe))
        .collect()
}

async fn provision_self_binary_payload(
    workspace_cas: &FileSystemCas,
    self_binary_dir_override: Option<&Path>,
) -> Result<crate::conductor_bridge::sync::provision::FetchedToolPayload, ProvisionFailure> {
    // The caller-set override is a host fact and wins over the test hook; the
    // running executable's directory is the fallback for a real installation.
    let env_dir = std::env::var_os(SELF_BINARY_DIR_ENV).map(std::path::PathBuf::from);
    if let Some(dir) = self_binary_source_dir(self_binary_dir_override, env_dir.as_deref()) {
        return provision_self_binary_payload_from_exe(workspace_cas, &dir.join("mediapm")).await;
    }
    #[cfg(test)]
    {
        // Default test fallback: use hermetic fixtures so existing sync tests
        // that provision self-payload tools remain runnable without 3 real
        // cross-built platform binaries on disk. The fixture is bound here so
        // its root lives exactly as long as this provisioning call.
        let fixture = SelfBinaryTestFixture::create();
        let fake_exe = fixture.dir().join("mediapm");
        return provision_self_binary_payload_from_exe(workspace_cas, &fake_exe).await;
    }
    #[cfg(not(test))]
    {
        let exe = std::env::current_exe().map_err(|error| ProvisionFailure {
            phase: ProvisionPhase::Fetch,
            source: MediaPmError::Workflow(format!("resolving mediapm binary path: {error}")),
        })?;
        provision_self_binary_payload_from_exe(workspace_cas, &exe).await
    }
}

/// Picks the directory the self-binary payload resolves its siblings from.
///
/// Precedence: the caller-set override, then `MEDIAPM_SELF_BINARY_DIR`, then
/// `None`, which means the running executable's own directory.
fn self_binary_source_dir<'a>(
    override_dir: Option<&'a Path>,
    env_dir: Option<&'a Path>,
) -> Option<&'a Path> {
    override_dir.or(env_dir)
}

/// First line of an example-only shim payload.
///
/// `mediapm-example-support`'s `platform_binaries::SHIM_HEADER` writes it, and no
/// real `mediapm` binary starts with it. A shim reaches this provisioner only
/// when an example staged one for a platform whose OS is the host OS, which
/// must fail loudly instead of executing text as an executable.
const EXAMPLE_SHIM_HEADER: &[u8] = b"mediapm-shim v1";

/// Tool id the self-binary payload README names.
///
/// The payload is the mediapm release set shared by every media tool whose
/// payload source is the running binary (`media-tagger`, `media-tag-edit`), so
/// a fixed id keeps one README (and one content map) for identical bytes.
const SELF_BINARY_PAYLOAD_TOOL_ID: &str = "mediapm";

/// Lowercase hex SHA-256 of `bytes`.
///
/// The payload README tabulates SHA-256, the digest a user can compare against
/// a published release checksum, while the content map addresses entries by
/// BLAKE3.
fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    format!("{:x}", sha2::Sha256::digest(bytes))
}

/// Whether `platform`'s payload is one only this host could run.
///
/// The OS alone decides, not the matrix entry: the macOS entry is fixed to
/// `aarch64`, so an `x86_64` macOS host matches no entry yet still cannot run a
/// macOS shim.
fn shim_is_refused(platform: Platform, host_os: &str) -> bool {
    platform.os == host_os
}

async fn provision_self_binary_payload_from_exe(
    workspace_cas: &FileSystemCas,
    current_exe: &Path,
) -> Result<crate::conductor_bridge::sync::provision::FetchedToolPayload, ProvisionFailure> {
    provision_self_binary_payload_with_host(
        workspace_cas,
        current_exe,
        mediapm_platforms::host(&PLATFORMS),
    )
    .await
}

/// Stages the self-binary payload for `host`.
///
/// `host` is the resolved matrix entry ([`mediapm_platforms::host`]). `None`
/// means this host is outside the matrix: it owns no payload, so staging fails
/// fast instead of provisioning the fixed-arch binary for its OS (an Intel mac
/// would otherwise get the `aarch64` macOS payload and fail at exec with no
/// diagnostic). Taking the answer as a parameter keeps both branches testable
/// on any host.
async fn provision_self_binary_payload_with_host(
    workspace_cas: &FileSystemCas,
    current_exe: &Path,
    host: Option<&Platform>,
) -> Result<crate::conductor_bridge::sync::provision::FetchedToolPayload, ProvisionFailure> {
    if host.is_none() {
        return Err(ProvisionFailure {
            phase: ProvisionPhase::Fetch,
            source: MediaPmError::Workflow(format!(
                "mediapm self-binary payload: this host ({}/{}) is not in the platform matrix ({}); build from source on a supported platform",
                std::env::consts::OS,
                std::env::consts::ARCH,
                PLATFORMS
                    .iter()
                    .map(|platform| format!("{}/{}", platform.os, platform.arch))
                    .collect::<Vec<_>>()
                    .join(", "),
            )),
        });
    }
    let resolved = resolve_self_binary_platforms(current_exe)?;
    let mut content_map = BTreeMap::new();
    let mut os_exec_paths = BTreeMap::new();
    // README provenance: the same table the downloaded path writes, gathered
    // while each release-set member is read.
    let mut readme_rows: Vec<(String, String, String)> = Vec::new();
    for entry in &resolved {
        let bytes = std::fs::read(&entry.source_path).map_err(|error| ProvisionFailure {
            phase: ProvisionPhase::Fetch,
            source: MediaPmError::Workflow(format!(
                "reading mediapm self-binary for {}/{} at '{}': {error}",
                entry.platform.os,
                entry.platform.arch,
                entry.source_path.display(),
            )),
        })?;
        if shim_is_refused(entry.platform, std::env::consts::OS)
            && bytes.starts_with(EXAMPLE_SHIM_HEADER)
        {
            return Err(ProvisionFailure {
                phase: ProvisionPhase::Fetch,
                source: MediaPmError::Workflow(format!(
                    "example shim invoked as an executable; the {}/{} payload at '{}' must be the real mediapm binary: build it on an {} {} host with `cargo platforms build`",
                    entry.platform.os,
                    entry.platform.arch,
                    entry.source_path.display(),
                    entry.platform.arch,
                    entry.platform.os,
                )),
            });
        }
        let sha256 = sha256_hex(&bytes);
        let hash = workspace_cas.put(bytes.into()).await.map_err(|error| ProvisionFailure {
            phase: ProvisionPhase::Process,
            source: MediaPmError::Workflow(format!(
                "storing mediapm self-binary for {}/{} in CAS: {error}",
                entry.platform.os, entry.platform.arch,
            )),
        })?;
        let key = entry.platform.content_key();
        readme_rows.push((key.clone(), sha256, entry.platform.release_name()));
        content_map.insert(key, hash.to_string());
        os_exec_paths.insert(entry.platform.os.to_string(), entry.platform.exec_name());
    }
    // The README documents the release set at the payload root, inside the
    // content map, so its own bytes are hashed and recorded like every other
    // payload entry. Rows arrive in platform matrix order, the order the
    // payload addresses its assets in.
    record_self_binary_readme(workspace_cas, &readme_rows, &mut content_map).await?;
    let canonical = crate::global::MEDIAPM_GIT_HASH.to_string();
    let hr = format!("{}+{}", env!("CARGO_PKG_VERSION"), canonical);
    Ok(crate::conductor_bridge::sync::provision::FetchedToolPayload {
        content_map,
        os_exec_paths,
        human_readable_version: hr,
        canonical_version: canonical.clone(),
        resolved_tag: None,
        resolved_version: Some(env!("CARGO_PKG_VERSION").to_string()),
        resolved_vcs_hash: Some(canonical),
        warnings: Vec::new(),
    })
}

/// Writes the self-binary payload README into the CAS and records it in
/// `content_map`.
///
/// `rows` are `(content-map key, SHA-256, release layout name)` in payload
/// order, each release layout name becoming the row's provenance. An empty
/// content map gets no README: it would turn an empty payload into a non-empty
/// one.
async fn record_self_binary_readme(
    workspace_cas: &FileSystemCas,
    rows: &[(String, String, String)],
    content_map: &mut BTreeMap<String, String>,
) -> Result<(), ProvisionFailure> {
    if content_map.is_empty() {
        return Ok(());
    }
    let rows: Vec<PayloadReadmeRow<'_>> = rows
        .iter()
        .map(|(path, sha256, provenance)| PayloadReadmeRow {
            path,
            sha256,
            provenance: PayloadReadmeProvenance::ReleaseLayout(provenance),
        })
        .collect();
    let readme = render_payload_readme(SELF_BINARY_PAYLOAD_TOOL_ID, &rows);
    let readme_hash =
        workspace_cas.put(readme.into_bytes().into()).await.map_err(|error| ProvisionFailure {
            phase: ProvisionPhase::Process,
            source: MediaPmError::Workflow(format!(
                "storing mediapm self-binary payload README in CAS: {error}"
            )),
        })?;
    if content_map.insert(PAYLOAD_README_FILE_NAME.to_string(), readme_hash.to_string()).is_some() {
        return Err(ProvisionFailure {
            phase: ProvisionPhase::Process,
            source: MediaPmError::Workflow(format!(
                "mediapm self-binary payload: '{PAYLOAD_README_FILE_NAME}' is already a content-map key"
            )),
        });
    }
    Ok(())
}

/// The pre-resolve `[res]` row of a fetch-provider entry.
///
/// The row is created before the lookup so the entry shows a child bar from
/// job start instead of only once its resolve returns. [`fill`](Self::fill)
/// renders the resolved version and lookup count, [`take`](Self::take) hands
/// the row to the fetch pass that finishes it, and a drop while the row is
/// still unfinished marks it failed, so an early return in the resolve arm
/// cannot leave it animating forever.
struct ResolveRow(Option<Arc<dyn ProgressBarApi>>);

impl ResolveRow {
    /// Creates the row for a fetch-provider entry. Self-binary and no-payload
    /// entries draw no phase bars, so they get no row.
    fn new(group: &dyn ProgressScreenApi, tool_id: &str, fetch_provider: bool) -> Self {
        Self(fetch_provider.then(|| {
            let bar = group.add_bar_with_prefix(
                0,
                &PrefixComponents {
                    tool_name: tool_id.to_string(),
                    phase: "res".to_string(),
                    ..Default::default()
                },
            );
            bar.set_animating(true);
            bar
        }))
    }

    /// Renders the resolve outcome on the row.
    fn fill(&self, tool_id: &str, human_readable_version: &str, metadata_fetch_count: u32) {
        if let Some(bar) = &self.0 {
            fill_resolve_bar(bar.as_ref(), tool_id, human_readable_version, metadata_fetch_count);
        }
    }

    /// Parks a row whose tool skipped after resolve, with the same skipped
    /// suffix the pre-resolve skip renders.
    fn finish_skipped(&self, metadata_cached: bool, metadata_fetch_count: u32) {
        if let Some(bar) = &self.0 {
            finish_skipped_resolve_bar(bar.as_ref(), metadata_cached, metadata_fetch_count);
        }
    }

    /// Hands the row to the fetch pass, which finishes it.
    fn take(mut self) -> Option<Arc<dyn ProgressBarApi>> {
        self.0.take()
    }
}

impl Drop for ResolveRow {
    fn drop(&mut self) {
        if let Some(bar) = &self.0
            && !bar.is_finished()
        {
            bar.finish_error();
        }
    }
}

/// Provisions a single tool entry: resolve metadata, skip checks, and fetch
/// the tool payload. Returns an [`EntryOutcome`] carrying all computed data;
/// state mutations happen in [`apply_entry_outcome`].
///
/// Returns [`ProvisionFailure`] instead when the tool cannot be provisioned.
/// The dependency gates/publisher wire this entry's same-step edges into the
/// provisioning pool: before the composite/skip check the entry awaits each
/// same-step dep's resolved version via `gates.dep_version`, publishes its own
/// bare version right after resolve, and before inlining awaits each dep's
/// pre-inline payload map via `gates.dep_own_map`. Because it awaits pool
/// edges, it is polled inline by the pool (never spawned) and may borrow
/// stack-local collaborators for the duration of the call.
///
/// This function is fully async and takes only immutable references (plus the
/// per-edge gates/publisher), so it can run concurrently for parallel
/// provisioning.
#[expect(
    clippy::too_many_arguments,
    reason = "the parameters are the distinct collaborators the pass reads (the generated document, live tool state, workspace CAS, tool cache, GitHub credential, progress screen, recheck override, self-binary directory override, per-edge gates/publisher and dep-index map); gathering them into a struct would relocate the list without narrowing any borrow"
)]
#[expect(
    clippy::too_many_lines,
    reason = "the first-skip check, the resolve, and the outcome branches all borrow the same entry data; splitting them would re-derive the identity and version decisions and widen the borrow surface across helpers"
)]
async fn provision_entry(
    entry: &ProvisionEntry,
    generated_doc: &NickelDocument,
    deployments: &ToolDeployments,
    live_state: &HashMap<String, Vec<ToolRegistryEntry>>,
    workspace_cas: &FileSystemCas,
    cache: &ToolDownloadCache,
    github_token: Option<&GitHubAuth<'_>>,
    effective_group: &dyn ProgressScreenApi,
    recheck_override: Option<ToolRecheck>,
    self_binary_dir_override: Option<&Path>,
    gates: &pool::DepGates,
    publisher: &mut pool::DepPublisher,
    dep_indices: &BTreeMap<String, usize>,
) -> Result<EntryOutcome, ProvisionFailure> {
    let tool_id = &entry.tool_id;
    let tool_req = &entry.tool_requirement;
    let is_builtin_code = is_builtin_source_ingest_requirement(tool_id);
    let recheck = recheck_override.unwrap_or(tool_req.recheck_seconds_value());

    if recheck == ToolRecheck::Never && prior_tool_record(live_state, tool_id).is_none() {
        tracing::info!(
            tool_id = %tool_id,
            "recheck_seconds=never but no recorded deployment exists; resolving"
        );
    }

    // First skip check: reuse a recorded deployment when the recheck policy
    // permits it and the record still describes the deployed spec. The policy
    // check comes first because it is the cheapest and it is the one that can
    // say "no" for every tool.
    //
    // Matching means what the skip path already requires: the newest record for
    // the id, a version spec the record satisfies, the content map the active
    // spec names, and a payload the workspace still holds. A mismatch falls
    // through to the resolve path instead of failing: a pin the deployed build
    // no longer satisfies is a normal state that re-provisioning repairs.
    if let Some(persisted) = prior_tool_record(live_state, tool_id)
        && recheck_permits_reuse(recheck, persisted.deployed_at)
    {
        let spec_matches = match &tool_req.version_spec_value() {
            ConfigVersionSpec::Latest | ConfigVersionSpec::Inherit => true,
            ConfigVersionSpec::Exact(fields) => {
                let resolved_spec = VersionSpec::Exact(fields.clone());
                spec_matches_entry(
                    &resolved_spec,
                    persisted.resolved_tag.as_deref(),
                    persisted.resolved_version.as_deref(),
                    persisted.resolved_vcs_hash.as_deref(),
                )
            }
        };
        if spec_matches
            && let Some((key, spec)) = find_active_tool_spec(generated_doc, deployments, tool_id)
            && content_map_hash(spec.runtime.value().content_map.value())
                == persisted.content_map_hash
            && workspace_content_map_is_available(
                workspace_cas,
                spec.runtime.value().content_map.value(),
            )
            .await
        {
            let own_map = strip_inlined_deps_keys(spec.runtime.value().content_map.value());
            // A first-skipped tool still resolves identity for its
            // dependents: publish its persisted bare version and its
            // reconstructed (pre-inline) own map so a same-step dependent's
            // composite and inlining can proceed without re-provisioning it.
            publisher
                .publish_version(own_version_segment(&persisted.canonical_version).to_string());
            publisher.publish_own_map(own_map);
            let tool_record = Box::new(ToolRegistryEntry {
                tool_id: tool_id.clone(),
                version: persisted.version.clone(),
                canonical_version: persisted.canonical_version.clone(),
                content_map_hash: persisted.content_map_hash.clone(),
                deployed_at: mediapm_utils::Timestamp::default(),
                resolved_tag: persisted.resolved_tag.clone(),
                resolved_version: persisted.resolved_version.clone(),
                resolved_vcs_hash: persisted.resolved_vcs_hash.clone(),
            });
            return Ok(EntryOutcome::Skipped { key: key.clone(), tool_record });
        }
    }

    // Resolve: get source descriptors from the provider. The tool's version
    // target drives resolution: a tag-pinned GitHub tool fetches that
    // release's assets; a bare vcs_hash/version pin resolves latest and the
    // validation below still compares.
    let payload_source = crate::tools::preset::payload_source_for_tool_id(tool_id);
    let resolve_row = ResolveRow::new(
        effective_group,
        tool_id,
        matches!(payload_source, crate::tools::preset::PayloadSource::Fetch),
    );
    let version_target = VersionSpec::from(&tool_req.version_spec_value());
    let mut resolved_canonical_version = String::new();
    // Composite canonical version (bare + gated same-step dep segments), kept
    // out of the resolve arm so the no-payload outcome can carry it.
    let mut resolved_composite = String::new();
    let mut resolved_tag_value: Option<String> = None;
    let mut resolved_version_value: Option<String> = None;
    let mut resolved_vcs_hash_value: Option<String> = None;
    let pre_resolved = match provider::resolve_tool_fetch(
        tool_id,
        &version_target,
        Some((cache, TOOL_METADATA_DOMAIN)),
        github_token,
    )
    .await
    {
        Ok((fetch, metadata)) => {
            resolve_row.fill(
                tool_id,
                &metadata.human_readable_version,
                metadata.metadata_fetch_count,
            );
            let human_readable_version = metadata.human_readable_version.clone();
            let canonical_version = metadata.canonical_version.clone();
            resolved_canonical_version.clone_from(&canonical_version);
            resolved_tag_value.clone_from(&metadata.resolved_tag);
            resolved_version_value.clone_from(&metadata.resolved_version);
            resolved_vcs_hash_value.clone_from(&metadata.resolved_vcs_hash);

            // Version validation.
            match &tool_req.version_spec_value() {
                ConfigVersionSpec::Exact(fields) => {
                    if let Some(hash) = &fields.vcs_hash
                        && resolved_canonical_version != *hash
                        && resolved_tag_value.as_deref() != Some(hash.as_str())
                    {
                        return Err(ProvisionFailure {
                            phase: ProvisionPhase::Resolve,
                            source: MediaPmError::Workflow(format!(
                                "requested vcs_hash {hash} but resolved canonical {resolved_canonical_version} and tag {}",
                                resolved_tag_value.as_deref().unwrap_or("(none)")
                            )),
                        });
                    }
                    if let Some(tag) = &fields.tag
                        && resolved_tag_value.as_deref() != Some(tag.as_str())
                    {
                        return Err(ProvisionFailure {
                            phase: ProvisionPhase::Resolve,
                            source: MediaPmError::Workflow(format!(
                                "requested tag {tag} but resolved {}",
                                resolved_tag_value.as_deref().unwrap_or("(none)")
                            )),
                        });
                    }
                    if let Some(ver) = &fields.version
                        && human_readable_version != *ver
                    {
                        return Err(ProvisionFailure {
                            phase: ProvisionPhase::Resolve,
                            source: MediaPmError::Workflow(format!(
                                "requested version {ver} but resolved {human_readable_version}"
                            )),
                        });
                    }
                }
                ConfigVersionSpec::Latest => {}
                ConfigVersionSpec::Inherit => {
                    return Err(ProvisionFailure {
                        phase: ProvisionPhase::Resolve,
                        source: MediaPmError::Workflow(
                            "'inherit' version_spec is only valid for dependencies, not global tool requirements"
                                .to_string(),
                        ),
                    });
                }
            }

            // Await same-step deps' resolved versions (the pool edges) and
            // fold them into this entry's composite canonical version in
            // place of the old live-state lookups. Each dep publishes its
            // bare version right after its own resolve, so this wait ends as
            // soon as the deps have resolved — not after they finish
            // fetching. A dep that is not a pool job (no edge) is skipped,
            // matching the ungated fallthrough of the old live-state path.
            let mut dep_segments: BTreeMap<String, String> = BTreeMap::new();
            for dep_id in collect_same_step_dep_ids(
                tool_id,
                tool_req,
                crate::tools::dependency::known_dependency_type,
            ) {
                if let Some(&idx) = dep_indices.get(&dep_id)
                    && let Some(version) = gates.dep_version(idx).await
                {
                    dep_segments.insert(dep_id, version);
                }
            }

            // Compute expected composite canonical_version for skip check.
            let expected_composite = compute_composite_canonical_version(
                &canonical_version,
                tool_id,
                tool_req,
                &dep_segments,
            );

            // Publish this entry's bare (pre-composite) version to its
            // dependents right after resolve, so a dependent's composite
            // check unblocks while this entry is still fetching. The bare
            // segment preserves the non-transitive rule (never a composite).
            publisher.publish_version(canonical_version.clone());
            resolved_composite.clone_from(&expected_composite);

            // Second skip check: composite match against live_state.
            //
            // Both arms justify a skip the same way, so this one reads the same
            // record the first arm reads — the newest deployment of this id —
            // and requires it to carry the composite this pass resolved *and*
            // the content map the document holds. Without the identity
            // condition, a pass reports the resolved build as skipped while the
            // document keeps another one, and the record it writes states a
            // canonical version beside a content hash from a different build.
            //
            // The map comparison is an equality, not a non-emptiness test: a
            // tool recorded with an empty content map is filed in the document
            // under its bare id, so both sides are empty and the two still
            // describe one build. Requiring a non-empty map on either side made
            // such a tool unskippable: every pass rewrote its record with a
            // fresh `deployed_at`, so an unchanged library's state churned on
            // each sync, which is the outcome a skip exists to prevent.
            //
            // Selecting the newest *composite-matching* record instead would
            // reach a different answer: when the newest deployment has moved on,
            // an older record can still match, and skipping for it reports a
            // build that deployment does not describe.
            //
            // A mismatch falls through to the fetch, which rewrites the spec the
            // record disagreed with, for the same reason the first arm does: a
            // record the deployed build no longer describes is a state
            // re-provisioning repairs rather than an error.
            let newest_record = prior_tool_record(live_state, tool_id);

            if let Some(record) = newest_record
                && record.canonical_version == expected_composite
                && let Some((key, spec)) =
                    find_active_tool_spec(generated_doc, deployments, tool_id)
                && content_map_hash(spec.runtime.value().content_map.value())
                    == record.content_map_hash
                && workspace_content_map_is_available(
                    workspace_cas,
                    spec.runtime.value().content_map.value(),
                )
                .await
            {
                // Build the skip outcome.
                let human_readable_version = metadata.human_readable_version.clone();
                let own_map = strip_inlined_deps_keys(spec.runtime.value().content_map.value());
                let backfill = ToolRegistryEntry {
                    tool_id: tool_id.clone(),
                    version: human_readable_version.clone(),
                    canonical_version: expected_composite.clone(),
                    content_map_hash: String::new(),
                    deployed_at: mediapm_utils::Timestamp::default(),
                    resolved_tag: metadata.resolved_tag.clone(),
                    resolved_version: metadata.resolved_version.clone(),
                    resolved_vcs_hash: metadata.resolved_vcs_hash.clone(),
                };
                let tool_record = Box::new(ToolRegistryEntry {
                    tool_id: tool_id.clone(),
                    version: human_readable_version,
                    canonical_version: expected_composite,
                    // The matched record's value, not a recomputation: the
                    // condition above just established that the two agree, and
                    // stating the identity this arm matched keeps a record from
                    // describing two builds at once.
                    content_map_hash: record.content_map_hash.clone(),
                    deployed_at: mediapm_utils::Timestamp::default(),
                    resolved_tag: metadata.resolved_tag,
                    resolved_version: metadata.resolved_version,
                    resolved_vcs_hash: metadata.resolved_vcs_hash,
                });
                // A skipped tool still contributes its reconstructed
                // (pre-inline) own map so a same-step dependent can inline it
                // without re-provisioning it.
                publisher.publish_own_map(own_map);
                resolve_row.finish_skipped(metadata.metadata_cached, metadata.metadata_fetch_count);
                return Ok(EntryOutcome::SkippedAfterResolve {
                    key: key.clone(),
                    backfill,
                    tool_record,
                });
            }

            let mut provision_metadata = metadata;
            provision_metadata.canonical_version = expected_composite;
            PreResolveOutcome::Resolved(fetch, provision_metadata)
        }
        Err(e) => {
            return Err(ProvisionFailure {
                phase: ProvisionPhase::Resolve,
                source: MediaPmError::Conductor(e),
            });
        }
    };

    // Fetch and import tool payload.
    let payload_result = match payload_source {
        crate::tools::preset::PayloadSource::SelfBinary => {
            provision_self_binary_payload(workspace_cas, self_binary_dir_override).await.map(Some)
        }
        crate::tools::preset::PayloadSource::Fetch => {
            let Some(resolve_bar) = resolve_row.take() else {
                return Err(ProvisionFailure {
                    phase: ProvisionPhase::Resolve,
                    source: MediaPmError::Workflow(
                        "fetch-provider entry lost its resolve progress row".to_string(),
                    ),
                });
            };
            fetch_and_import_tool_payload(
                workspace_cas,
                tool_id,
                cache,
                effective_group,
                resolve_bar,
                pre_resolved,
            )
            .await
        }
        crate::tools::preset::PayloadSource::NoPayload => Ok(None),
    };

    match payload_result {
        Ok(Some(mut payload)) => {
            // Publish this tool's own pre-inline payload map so a same-step
            // dependent can inline it. Published before this tool's own
            // inlining so a dependent unblocks as soon as the payload exists
            // (after this tool's fetch AND process — the map is only known
            // once the bytes are CAS-imported); the map is exactly this
            // tool's own keys, never its deps' inlined keys (non-transitive).
            let pre_inline = payload.content_map.clone();
            publisher.publish_own_map(pre_inline);

            // Await same-step deps' pre-inline payload maps (the pool edges)
            // and inline them into this tool's content map under
            // `deps/<dep_id>/`. This runs after this tool's own fetch, so the
            // wait covers only the deps' processing, not this tool's.
            let mut dep_maps: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
            for dep_id in collect_same_step_dep_ids(
                tool_id,
                tool_req,
                crate::tools::dependency::known_dependency_type,
            ) {
                if let Some(&idx) = dep_indices.get(&dep_id)
                    && let Some(map) = gates.dep_own_map(idx).await
                {
                    dep_maps.insert(dep_id, map);
                }
            }
            payload.content_map.extend(inline_same_step_deps(
                tool_id,
                tool_req,
                &dep_maps,
                crate::tools::dependency::known_dependency_type,
            ));

            Ok(EntryOutcome::Fetched { tool_id: tool_id.clone(), payload })
        }
        Ok(None) => {
            // No payload (a builtin, or a tool with no sources): publish an empty
            // own map and carry the composite computed at resolve time.
            publisher.publish_own_map(BTreeMap::new());
            Ok(EntryOutcome::FetchedNone {
                tool_id: tool_id.clone(),
                is_builtin_code,
                canonical_version: resolved_composite,
                resolved_tag: resolved_tag_value,
                resolved_version: resolved_version_value,
                resolved_vcs_hash: resolved_vcs_hash_value,
            })
        }
        // `fetch_and_import_tool_payload` tags its errors with the fetch or
        // process phase; pass the phase-tagged failure straight through.
        Err(failure) => Err(failure),
    }
}

/// Counts each tool-sync entry's completion exactly once against the
/// caller's `syncing tools` overall bar.
///
/// The bar's position means tools completed / total (spec R2). The pool
/// calls [`advance_once`](Self::advance_once) when an entry's provision
/// future settles, which moves the bar during the visible download phase;
/// the post-pool apply pass may re-assert the same index and is absorbed.
/// A raw `pb.advance(1)` on this bar is forbidden: two call sites that each
/// believe they own an outcome double-count under the first refactor.
pub(crate) struct OverallProgress {
    /// The `syncing tools` overall bar this counter drives.
    bar: Arc<dyn ProgressBarApi>,
    /// Entry indices already counted: `insert` returning `false` means an
    /// earlier call already advanced for that index, so this ask is absorbed.
    advanced: Mutex<HashSet<usize>>,
}

impl OverallProgress {
    /// Wrap the phase's overall bar in a per-entry counter.
    pub(crate) fn new(bar: &Arc<dyn ProgressBarApi>) -> Self {
        Self { bar: Arc::clone(bar), advanced: Mutex::new(HashSet::new()) }
    }

    /// Advance the overall bar for `entry_index`, at most once ever.
    pub(crate) fn advance_once(&self, entry_index: usize) {
        let counted =
            self.advanced.lock().expect("overall progress counter lock").insert(entry_index);
        if counted {
            self.bar.advance(1);
        }
    }
}

/// What a reconciled tool did to the record the previous run left behind.
///
/// The `mediapm tool sync` summary counts tools by this classification, so a
/// script that keys off `updated` learns whether an artifact actually changed
/// rather than whether the pass touched the tool's entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CountedChange {
    /// No record for the tool existed before this pass.
    Added,
    /// A record existed and the tool's identity changed.
    Updated,
    /// A record existed and named the same identity, so nothing was deployed.
    Unchanged,
}

/// Classifies a reconciled tool against the record the previous run left behind,
/// or the one an earlier entry of the same pass pushed when a tool resolves
/// twice.
///
/// A tool's identity is its canonical version together with its content-map
/// hash: the canonical version names the upstream artifact set a tool resolved
/// to, and the hash names the bytes this workspace holds for it. An entry that
/// matched both is the tool that was already deployed, so re-registering it
/// writes the same artifact under a new timestamp and is not an update.
///
/// A tool with no content map — every builtin — carries an empty hash, so its
/// identity is its canonical version alone, which is the mediapm build it
/// shipped in.
fn classify_tool_change(
    prior: Option<&ToolRegistryEntry>,
    new: &ToolRegistryEntry,
) -> CountedChange {
    let Some(prior) = prior else {
        return CountedChange::Added;
    };
    if prior.canonical_version == new.canonical_version
        && prior.content_map_hash == new.content_map_hash
    {
        CountedChange::Unchanged
    } else {
        CountedChange::Updated
    }
}

/// The record the previous run left for a tool, if it left one.
///
/// The registry keeps every deployment of a tool, so the newest one is what the
/// tool ran as: an older record describes an artifact this workspace may no
/// longer hold.
fn prior_tool_record<'a>(
    live_state: &'a HashMap<String, Vec<ToolRegistryEntry>>,
    tool_id: &str,
) -> Option<&'a ToolRegistryEntry> {
    live_state.get(tool_id)?.iter().max_by_key(|entry| entry.deployed_at)
}

/// Content-addressed identity of a tool payload's content map.
///
/// The record's [`ToolRegistryEntry::content_map_hash`] and a generated
/// document's `{name}@{hash}` key are both this value, so the comparison that
/// decides whether a persisted record still describes the deployed spec reads
/// the one function that computes it. An empty map answers the empty string: a
/// tool that stages nothing has no content identity, and the document keys it
/// by its bare name.
///
/// Exposed because a caller that seeds a [`ToolRegistryEntry`] for a document it
/// also holds has to state the same identity the sync would record, and the
/// alternative is a second spelling of this computation in the caller.
///
/// # Panics
///
/// Panics when the map cannot be serialized to JSON, which a
/// `BTreeMap<String, String>` never does.
#[must_use]
pub fn content_map_hash(content_map: &BTreeMap<String, String>) -> String {
    if content_map.is_empty() {
        return String::new();
    }
    let json = serde_json::to_string(content_map).expect("content_map serializes to JSON");
    format!("blake3:{}", blake3::hash(json.as_bytes()).to_hex())
}

/// Namespace prefix for every mediapm-provisioned conductor tool.
const MEDIAPM_TOOL_NAMESPACE: &str = "mediapm.tools";

/// Returns the conductor catalogue key for a mediapm-provisioned tool.
///
/// Managed tools live in the reserved `mediapm.tools.` namespace so they can
/// never collide with a user-defined tool. The key carries the content-map
/// hash when one exists, so each deployment is addressable by its exact id.
#[must_use]
pub(crate) fn managed_tool_key(tool_id: &str, content_map_hash: &str) -> String {
    if content_map_hash.is_empty() {
        format!("{MEDIAPM_TOOL_NAMESPACE}.{tool_id}")
    } else {
        format!("{MEDIAPM_TOOL_NAMESPACE}.{tool_id}@{content_map_hash}")
    }
}

/// Cached set of conductor builtin ids (e.g. `import@v1`).
///
/// `registered_builtin_ids()` builds a fresh `HashSet<String>` per call; this
/// computes it once so logical-id parsing does not allocate on every invocation.
fn registered_builtin_ids_cached() -> &'static HashSet<String> {
    static IDS: OnceLock<HashSet<String>> = OnceLock::new();
    IDS.get_or_init(mediapm_conductor::tools::registered_builtin_ids)
}

/// Returns the logical mediapm tool id from a conductor tool id.
///
/// Accepts the new prefixed form (`mediapm.tools.ffmpeg@<hash>` or
/// `mediapm.tools.ffmpeg`), the legacy hashed form (`ffmpeg@blake3:<hash>`),
/// and a bare logical id (`ffmpeg`). The result is the logical id used by
/// preset and policy lookup.
///
/// Conductor builtin ids such as `import@v1` use `@` for their own versioning
/// and are returned unchanged (except namespace stripping, which does not
/// apply to them).
#[must_use]
pub fn managed_tool_logical_id(conductor_tool_id: &str) -> &str {
    let bare = conductor_tool_id
        .strip_prefix(MEDIAPM_TOOL_NAMESPACE)
        .and_then(|rest| rest.strip_prefix('.'))
        .unwrap_or(conductor_tool_id);
    match bare.split_once('@') {
        Some((id, _hash)) if !registered_builtin_ids_cached().contains(bare) => id,
        _ => bare,
    }
}

/// Returns the legacy (unprefixed) key for a prefixed managed tool key.
///
/// A prefixed key `mediapm.tools.ffmpeg@<hash>` maps to `ffmpeg@<hash>`. A
/// prefixed bare key `mediapm.tools.ffmpeg` maps to `ffmpeg`. Non-prefixed keys
/// return `None`.
#[must_use]
pub(crate) fn legacy_tool_key_from_prefixed(conductor_tool_id: &str) -> Option<String> {
    let rest = conductor_tool_id.strip_prefix(MEDIAPM_TOOL_NAMESPACE)?.strip_prefix('.')?;
    Some(rest.to_owned())
}

/// Ensures a prefixed catalog entry exists for a managed tool that is still
/// recorded under a legacy key.
///
/// Migration keeps the legacy key resolvable for steps that still reference it
/// (so cache hits survive) while also publishing the prefixed active key.
fn ensure_prefixed_tool_alias(
    generated_doc: &mut NickelDocument,
    existing_key: &str,
    tool_id: &str,
    content_map_hash: &str,
) {
    let prefixed = managed_tool_key(tool_id, content_map_hash);
    if prefixed == existing_key || generated_doc.tools.value().contains_key(&prefixed) {
        return;
    }
    let Some(spec) = generated_doc.tools.value().get(existing_key).cloned() else {
        return;
    };
    // Production builtins keep their builtin-id identity; never alias them into
    // the managed namespace.
    if matches!(spec.kind, mediapm_conductor::ToolKindSpec::Builtin { .. }) {
        return;
    }
    let mut prefixed_spec = spec;
    prefixed_spec.name.clone_from(&prefixed);
    generated_doc.tools.value_mut().insert(prefixed, prefixed_spec);
}

/// Stamp the current preset's policy into an already-persisted tool spec.
///
/// Applies a mediapm per-tool runtime override onto a conductor tool runtime.
///
/// Merge rules (D18/R): per-field override over preset/registry default;
/// `inherited_env_vars` union, sorted and deduped; explicit `pure` override wins;
/// `max_concurrent_calls`/`max_retries` override verbatim. `content_map` and
/// `payload_staging` are mediapm-owned and never touched.
fn apply_runtime_override(runtime: &mut ToolRuntime, tool_req: &crate::config::ToolRequirement) {
    let o = tool_req.runtime_value();
    if let Some(v) = o.pure.as_stated() {
        runtime.pure = mediapm_utils::Value::Resolved::Explicit(Some(*v));
    }
    if let Some(extra) = o.inherited_env_vars.as_stated() {
        if !extra.is_empty() {
            let mut merged: BTreeSet<String> =
                runtime.inherited_env_vars.value().iter().cloned().collect();
            merged.extend(extra.iter().cloned());
            runtime.inherited_env_vars =
                mediapm_utils::Value::Resolved::Explicit(merged.into_iter().collect());
        }
    }
    if let Some(v) = o.max_concurrent_calls.as_stated() {
        runtime.max_concurrent_calls = mediapm_utils::Value::Resolved::Explicit(*v);
    }
    if let Some(n) = o.max_retries.as_stated() {
        runtime.max_retries = mediapm_utils::Value::Resolved::Explicit(*n);
    }
}

/// A skipped entry reuses the document's spec instead of building a new one, so
/// the policy the preset states today has to be written into that spec: the
/// document is the only copy a step reads, and a skip is not a reason to carry
/// last run's retry count forward.
fn stamp_preset_policy(
    generated_doc: &mut NickelDocument,
    deployments: &ToolDeployments,
    conductor_tool_id: &str,
    max_input_slots: u32,
    max_output_slots: u32,
    tool_req: &crate::config::ToolRequirement,
) {
    let logical_id = managed_tool_logical_id(conductor_tool_id);
    if !crate::tools::preset::is_known_tool_id(logical_id) {
        // A mediapm-managed key must resolve to a known preset; a missing
        // registry entry is a bug, not a silent skip. Genuinely non-managed
        // keys (conductor builtins, user-defined tools) have no preset to
        // stamp.
        debug_assert!(
            !conductor_tool_id.starts_with(MEDIAPM_TOOL_NAMESPACE),
            "managed tool missing from preset registry: {conductor_tool_id} (logical id: {logical_id})"
        );
        // Still apply user runtime overrides for known builtin specs (e.g. import@v1 skip path).
        apply_runtime_override_to_doc_entry(
            generated_doc,
            deployments,
            conductor_tool_id,
            tool_req,
        );
        return;
    }
    // A media tool that resolves to a conductor builtin (for example `import`)
    // has no executable preset/runtime to stamp; but a user runtime override
    // may still apply to the builtin spec (D18).
    if !matches!(
        crate::tools::preset::conductor_kind(logical_id),
        crate::tools::preset::ConductorKind::Executable
    ) {
        apply_runtime_override_to_doc_entry(
            generated_doc,
            deployments,
            conductor_tool_id,
            tool_req,
        );
        return;
    }
    let limits = resolve_ffmpeg_slot_limits(max_input_slots, max_output_slots);
    // Every provisioned executable tool takes its runtime policy from its preset.
    // No list decides which tools are exempt.
    let preset_runtime =
        build_tool_spec(logical_id, BTreeMap::new(), &BTreeMap::new(), limits).runtime();
    // Resolve the key first and mutate second: holding a `&ToolSpec` from the
    // lookup across the `get_mut` would borrow the document twice.
    let key = find_active_tool_spec(generated_doc, deployments, conductor_tool_id)
        .map(|(key, _spec)| key.clone())
        .or_else(|| {
            generated_doc
                .tools
                .value()
                .contains_key(conductor_tool_id)
                .then(|| conductor_tool_id.to_string())
        });
    let Some(key) = key else {
        return;
    };
    let Some(entry) = generated_doc.tools.value_mut().get_mut(&key) else {
        return;
    };
    let runtime = entry.runtime.value_mut();
    runtime.pure = preset_runtime.pure;
    runtime.inherited_env_vars = preset_runtime.inherited_env_vars;
    runtime.max_concurrent_calls = preset_runtime.max_concurrent_calls;
    runtime.max_retries = preset_runtime.max_retries;
    apply_runtime_override(runtime, tool_req);
    // T2: mutating through a Default wrapper keeps origin Default and the
    // encoder drops the whole runtime. Promote the wrapper so explicit inner
    // fields survive encoding.
    if entry.runtime.is_default() {
        entry.runtime = entry.runtime.clone().materialized();
    }
}

/// Applies only the user runtime override to an existing doc entry (no preset stamp).
///
/// For builtins there is no preset baseline; reset the overrideable fields to
/// defaults (registry/conductor resolves them) then apply explicit overrides.
fn apply_runtime_override_to_doc_entry(
    generated_doc: &mut NickelDocument,
    deployments: &ToolDeployments,
    conductor_tool_id: &str,
    tool_req: &crate::config::ToolRequirement,
) {
    let logical_id = managed_tool_logical_id(conductor_tool_id);
    let key = find_active_tool_spec(generated_doc, deployments, conductor_tool_id)
        .map(|(key, _spec)| key.clone())
        .or_else(|| {
            generated_doc
                .tools
                .value()
                .contains_key(conductor_tool_id)
                .then(|| conductor_tool_id.to_string())
        })
        .or_else(|| {
            // Builtin specs are keyed by builtin id (e.g. "import@v1"); the
            // mediapm tool id may be the logical name ("import").
            if generated_doc.tools.value().contains_key(logical_id) {
                Some(logical_id.to_string())
            } else {
                // Try resolving mediapm tool id to builtin id.
                let kind = crate::tools::preset::conductor_kind(logical_id);
                if let crate::tools::preset::ConductorKind::Builtin(builtin_id) = kind {
                    generated_doc
                        .tools
                        .value()
                        .contains_key(builtin_id)
                        .then(|| builtin_id.to_string())
                } else {
                    None
                }
            }
        });
    let Some(key) = key else {
        return;
    };
    if let Some(entry) = generated_doc.tools.value_mut().get_mut(&key) {
        // Reset only overrideable fields; keep mediapm-owned content_map/payload_staging.
        let defaults = ToolRuntime::default();
        let runtime = entry.runtime.value_mut();
        runtime.pure = defaults.pure;
        runtime.inherited_env_vars = defaults.inherited_env_vars;
        runtime.max_concurrent_calls = defaults.max_concurrent_calls;
        runtime.max_retries = defaults.max_retries;
        apply_runtime_override(runtime, tool_req);
        // T2: mutating through a Default wrapper keeps origin Default and the
        // encoder drops the whole runtime. Promote the wrapper so explicit inner
        // fields survive encoding.
        if entry.runtime.is_default() {
            entry.runtime = entry.runtime.clone().materialized();
        }
    }
}

/// Applies a single entry outcome to the shared mutable state.
///
/// This is the ordered-merge half of the provisioning design: outcomes are
/// produced concurrently by the provisioning pool (see `reconcile_desired_tools`)
/// and applied sequentially in entry index order here, after the whole pool
/// has succeeded. Same-step dep inlining and dep-gated composites happen in
/// [`provision_entry`]; this pass only merges the finished result.
///
/// The trailing `entry_index`/`progress` pair re-asserts this entry against
/// the caller's [`OverallProgress`] in the skip arms. The pool already
/// counted every entry when its future settled, so the re-assert is absorbed
/// today; it matters for a skip decided outside the pool, which must land
/// exactly once if its index never advanced.
#[expect(
    clippy::too_many_arguments,
    reason = "this is the ordered-merge half of the provisioning design, so it deliberately takes every shared collection the merge can touch rather than hiding the merge surface behind accessors"
)]
#[expect(
    clippy::too_many_lines,
    reason = "ordered merge of provision outcomes is a single cohesive state machine; splitting would scatter the invariants across helpers"
)]
fn apply_entry_outcome(
    entry: &ProvisionEntry,
    outcome: EntryOutcome,
    generated_doc: &mut NickelDocument,
    deployments: &ToolDeployments,
    report: &mut ToolSyncReport,
    live_state: &mut HashMap<String, Vec<ToolRegistryEntry>>,
    entry_index: usize,
    progress: &OverallProgress,
) -> Option<String> {
    let tool_req = &entry.tool_requirement;

    match outcome {
        EntryOutcome::Skipped { key, tool_record } => {
            // A skip reuses the persisted document spec, so the preset's current
            // policy must still be stamped into that one spec: skipping a
            // download is not a reason to keep a stale retry count.
            stamp_preset_policy(
                generated_doc,
                deployments,
                &key,
                tool_req.max_input_slots_value(),
                tool_req.max_output_slots_value(),
                tool_req,
            );
            ensure_prefixed_tool_alias(
                generated_doc,
                &key,
                &tool_record.tool_id,
                &tool_record.content_map_hash,
            );
            let resolved_key = key.clone();
            report.tool_records.push(*tool_record);
            report.tools_skipped += 1;
            progress.advance_once(entry_index);
            Some(resolved_key)
        }
        EntryOutcome::SkippedAfterResolve { key, backfill, tool_record, .. } => {
            stamp_preset_policy(
                generated_doc,
                deployments,
                &key,
                tool_req.max_input_slots_value(),
                tool_req.max_output_slots_value(),
                tool_req,
            );
            ensure_prefixed_tool_alias(
                generated_doc,
                &key,
                &tool_record.tool_id,
                &tool_record.content_map_hash,
            );
            let resolved_key = key.clone();
            report.resolved_field_backfills.push(backfill);
            report.tool_records.push(*tool_record);
            report.tools_skipped += 1;
            progress.advance_once(entry_index);
            Some(resolved_key)
        }
        EntryOutcome::Fetched { tool_id, mut payload } => {
            // Chain-member failures a later member covered: the tool
            // provisioned, but a source it declares does not serve. The sync
            // summary colours a non-empty warning list as a warning rather
            // than an error, so the run still succeeds while saying so.
            report.warnings.append(&mut payload.warnings);
            // Compute content-addressed hash. The payload's content map was
            // already inlined with same-step dep payloads by `provision_entry`.
            let map_hash: String = content_map_hash(&payload.content_map);

            let ffmpeg_limits = resolve_ffmpeg_slot_limits(
                tool_req.max_input_slots_value(),
                tool_req.max_output_slots_value(),
            );
            let mut definition = build_tool_spec(
                &tool_id,
                payload.content_map,
                &payload.os_exec_paths,
                ffmpeg_limits,
            );
            // The provider resolved this human-readable version, so the
            // generated document can carry the claim it actually made. A
            // workflow row reads it back through the merged tool spec.
            definition.spec_mut().version = mediapm_utils::Value::Resolved::Explicit(Some(
                payload.human_readable_version.clone(),
            ));
            let tool_key = managed_tool_key(&tool_id, &map_hash);
            let mut spec = definition.into_spec();
            // Every mediapm-provisioned tool is a non-builtin entry in the
            // reserved namespace; the spec name is the exact catalogue key so a
            // step can reference it by id.
            spec.name.clone_from(&tool_key);
            apply_runtime_override(spec.runtime.value_mut(), tool_req);

            let record = ToolRegistryEntry {
                tool_id: tool_id.clone(),
                version: payload.human_readable_version,
                canonical_version: payload.canonical_version,
                content_map_hash: map_hash.clone(),
                deployed_at: mediapm_utils::Timestamp::now(),
                resolved_tag: payload.resolved_tag,
                resolved_version: payload.resolved_version,
                resolved_vcs_hash: payload.resolved_vcs_hash,
            };
            match classify_tool_change(prior_tool_record(live_state, &tool_id), &record) {
                CountedChange::Added => report.tools_added += 1,
                CountedChange::Updated => report.tools_updated += 1,
                CountedChange::Unchanged => report.tools_skipped += 1,
            }
            live_state.entry(tool_id.clone()).or_default().push(record.clone());
            report.tool_records.push(record);

            generated_doc.tools.value_mut().insert(tool_key.clone(), spec);
            Some(tool_key)
        }
        EntryOutcome::FetchedNone {
            tool_id,
            is_builtin_code,
            canonical_version,
            resolved_tag,
            resolved_version,
            resolved_vcs_hash,
        } => {
            // A tool that resolves without a payload still needs a spec the
            // workflow row can name; a document that already holds one keeps it.
            // The conductor's import builtin is registered under its own keyed
            // entry, so this branch never writes a spec for it.
            let resolved_key = if is_builtin_code {
                // Still apply user runtime overrides to the builtin spec (D18).
                apply_runtime_override_to_doc_entry(generated_doc, deployments, &tool_id, tool_req);
                None
            } else {
                let tool_key = managed_tool_key(&tool_id, "");
                let entry = generated_doc.tools.value_mut().entry(tool_key.clone()).or_insert_with(|| {
                    // A no-payload stub has no runnable command, but its runtime
                    // policy must still match the tool's declared definition (for
                    // example an impure tool stays impure) so the generated
                    // document never contradicts real tool behavior.
                    let stub_runtime = if crate::tools::preset::is_known_tool_id(&tool_id) {
                        let limits = resolve_ffmpeg_slot_limits(
                            crate::config::defaults::DEFAULT_FFMPEG_MAX_INPUT_SLOTS,
                            crate::config::defaults::DEFAULT_FFMPEG_MAX_OUTPUT_SLOTS,
                        );
                        mediapm_utils::Value::Resolved::Default(
                            build_tool_spec(&tool_id, BTreeMap::new(), &BTreeMap::new(), limits)
                                .runtime(),
                        )
                    } else {
                        mediapm_utils::Value::Resolved::Default(ToolRuntime::default())
                    };
                    ToolSpec {
                        version: mediapm_utils::Value::Resolved::Default(None),
                        name: tool_key.clone(),
                        kind: mediapm_conductor::ToolKindSpec::Executable {
                            command: Vec::new(),
                            env_vars: BTreeMap::new(),
                            success_codes: vec![0],
                        },
                        inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
                        default_inputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
                        outputs: mediapm_utils::Value::Resolved::Default(BTreeMap::new()),
                        runtime: stub_runtime,
                    }
                });
                apply_runtime_override(entry.runtime.value_mut(), tool_req);
                // T2: same Default-wrapper footgun as the other stamp paths.
                if entry.runtime.is_default() {
                    entry.runtime = entry.runtime.clone().materialized();
                }
                Some(tool_key)
            };
            let record = ToolRegistryEntry {
                tool_id: tool_id.clone(),
                version: format!(
                    "{}+{}",
                    env!("CARGO_PKG_VERSION"),
                    crate::global::MEDIAPM_GIT_HASH
                ),
                canonical_version,
                content_map_hash: String::new(),
                deployed_at: mediapm_utils::Timestamp::now(),
                resolved_tag,
                resolved_version,
                resolved_vcs_hash,
            };
            match classify_tool_change(prior_tool_record(live_state, &tool_id), &record) {
                CountedChange::Added => report.tools_added += 1,
                CountedChange::Updated => report.tools_updated += 1,
                CountedChange::Unchanged => report.tools_skipped += 1,
            }
            live_state.entry(tool_id.clone()).or_default().push(record.clone());
            report.tool_records.push(record);
            resolved_key
        }
    }
}

/// Returns whether every hash in a string content map is present in `cas`.
///
/// Presence, not integrity: `stat` answers from the store's metadata without
/// reading the payload, which is all a skip decision needs. Whether the bytes
/// behind a present object verify is the store's own read policy
/// (verify-on-read), applied when a step actually reads them; paying a full
/// read here would verify every tool payload on every pass just to decide
/// whether to reuse it.
async fn workspace_content_map_is_available(
    cas: &impl CasApi,
    content_map: &BTreeMap<String, String>,
) -> bool {
    for hash_str in content_map.values() {
        if let Ok(hash) = hash_str.parse::<Hash>()
            && cas.stat(hash).await.is_err()
        {
            return false;
        }
    }
    true
}

/// What one reconciliation pass answers: its report.
///
/// Payloads are materialized on demand when a step resolves a tool, and the
/// guard that keeps one alive is held by that step, not by the sync: a pass
/// that kept a guard for every active tool would pin payloads no step uses.
pub(crate) struct ToolSyncOutcome {
    /// What the pass recorded, for the summary and the persisted registry.
    pub(crate) report: ToolSyncReport,
    /// The generated document exactly as the pass last wrote it.
    ///
    /// The pass loads, rewrites, and saves this document itself; handing the
    /// final value back lets the caller reconcile the media workflows into the
    /// same content instead of re-reading and re-evaluating the file it just
    /// wrote.
    pub(crate) generated_doc: mediapm_conductor::NickelDocument,
}

#[cfg(test)]
impl ToolSyncOutcome {
    /// Answers the report.
    ///
    /// A test drives one reconciliation pass and asserts on its counts; it runs
    /// no phase that executes from a payload.
    pub(crate) fn into_report(self) -> ToolSyncReport {
        self.report
    }

    /// Answers the report and the generated document the pass finished with.
    ///
    /// The document is what the pass last saved; a caller that reconciles more
    /// into it (or runs from it) asserts against the same content the file holds
    /// by encoding this value and comparing it with the file bytes.
    pub(crate) fn into_parts(self) -> (ToolSyncReport, mediapm_conductor::NickelDocument) {
        (self.report, self.generated_doc)
    }
}

/// Summary of one `mediapm tool sync` reconciliation pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ToolSyncReport {
    /// Number of tools the recorded registry held no entry for, so the pass
    /// deployed them.
    pub(crate) tools_added: usize,
    /// Number of tools removed (no longer in desired set).
    pub(crate) tools_removed: usize,
    /// Number of tools whose canonical version or content-map hash differs from
    /// the newest recorded entry, so the pass deployed a different artifact.
    pub(crate) tools_updated: usize,
    /// Number of tools the pass deployed nothing new for: their canonical
    /// version was already provisioned, or the reconciled identity matched the
    /// newest recorded entry.
    pub(crate) tools_skipped: usize,
    /// Number of tools that failed to provision.
    ///
    /// Fail-fast returns the first failure as an error before a report is
    /// returned, so this is zero on every report a caller sees today. It is a
    /// field rather than an inference from warnings so the step glyph's
    /// shortfall branch reads a count.
    pub(crate) tools_failed: usize,
    /// Number of tool entries removed from the generated conductor document
    /// during the wholesale rewrite (condition 3 of the two-file model):
    /// stale managed versions whose `content_map` was cleared, plus manual
    /// entries mediapm did not produce (they belong in the user-owned
    /// `mediapm.conductor.ncl`).
    pub(crate) pruned_tools: usize,
    /// Non-fatal warnings collected during reconciliation.
    pub(crate) warnings: Vec<String>,
    /// Per-tool deployment records populated during provisioning.
    /// Flat list ordered by iteration order of `desired_tools`.
    pub(crate) tool_records: Vec<ToolRegistryEntry>,
    /// Skip-path backfill records: fresh provider-resolved metadata for tools
    /// that were skipped because their canonical version was already
    /// provisioned. Applied in place to the persisted registry by the service
    /// layer (fills `None` resolved fields only).
    pub(crate) resolved_field_backfills: Vec<ToolRegistryEntry>,
}

/// Records what the sync's `GitHub` requests learned about the credential.
///
/// A rejection yields one warning per sync, whichever request saw it first.
/// The credential's account is not reported: the start banner names every
/// stored service from `auth.json`, and a second, GitHub-only line at the end
/// would say the same thing later.
fn record_github_auth(report: &mut ToolSyncReport, auth: Option<&GitHubAuth<'_>>) {
    // The authenticated flag stays as internal evidence: a rejected token is
    // the only reportable outcome, and a debug trace keeps the distinction
    // between "used and accepted" and "never used" visible when diagnosing.
    if auth.is_some_and(GitHubAuth::authenticated) {
        tracing::debug!("stored GitHub credential authenticated this sync's requests");
    }
    if let Some(warning) = auth.and_then(GitHubAuth::rejection_warning) {
        report.warnings.push(warning.to_owned());
    }
}

/// Applies skip-path resolved-field backfills to the persisted managed-tool
/// registry in place.
///
/// For each backfill entry, finds the stored entry with the same
/// `(tool_id, canonical_version)` and fills only `None` resolved_* fields
/// from the backfill's fresh provider metadata. Existing `Some` values are
/// never overwritten, identity fields (`version`, `canonical_version`,
/// `content_map_hash`, `deployed_at`) are preserved, and why-empty fields
/// stay `None` (backfills never invent values — providers return `None` for
/// them). No-op when nothing differs, keeping re-sync state.json
/// byte-identical.
pub(crate) fn apply_resolved_field_backfills(
    managed_tools: &mut [ToolRegistryEntry],
    backfills: &[ToolRegistryEntry],
) {
    for backfill in backfills {
        let Some(existing) = managed_tools.iter_mut().find(|e| {
            e.tool_id == backfill.tool_id && e.canonical_version == backfill.canonical_version
        }) else {
            continue;
        };
        if existing.resolved_tag.is_none() {
            existing.resolved_tag.clone_from(&backfill.resolved_tag);
        }
        if existing.resolved_version.is_none() {
            existing.resolved_version.clone_from(&backfill.resolved_version);
        }
        if existing.resolved_vcs_hash.is_none() {
            existing.resolved_vcs_hash.clone_from(&backfill.resolved_vcs_hash);
        }
    }
}

/// A single entry in the provisioning pipeline.
#[derive(Clone)]
struct ProvisionEntry {
    /// Bare `tool_id` used for provider resolution (e.g., "ffmpeg").
    tool_id: String,
    /// The tool requirement to apply when provisioning this entry.
    tool_requirement: ToolRequirement,
    /// Whether this entry came from the user config or was auto-vivified.
    kind: EntryKind,
}

#[derive(Clone)]
enum EntryKind {
    /// Entry from the user's `tools.<id>` config.
    Explicit,
    /// Auto-vivified from a dependency declaration.
    Dep,
}

/// Resolve a dependency's effective version spec, converting from
/// [`ConfigVersionSpec`] (serde type, may contain `Inherit`) to
/// [`VersionSpec`] (clean resolved type, no `Inherit`).
///
/// - `ConfigVersionSpec::Inherit` → look up the dependency tool's global
///   `version_spec` in `global_requirements` and return that (resolved to
///   `VersionSpec::Latest` or `VersionSpec::Exact`).
/// - `ConfigVersionSpec::Exact(...)` / `ConfigVersionSpec::Latest` → convert
///   directly to the corresponding `VersionSpec` variant.
///
/// This is the single boundary point where `ConfigVersionSpec::Inherit`
/// is resolved away before reaching internal code.
///
/// # Errors
///
/// Returns [`MediaPmError::ConfigValidation`] with `MPM-E002` when inherit
/// cannot be resolved because the tool is not configured.
/// Returns [`MediaPmError::ConfigValidation`] with `MPM-E003` on circular inherit.
pub(crate) fn resolve_dep_version_spec(
    dep_spec: &ConfigVersionSpec,
    dep_tool_id: &str,
    global_requirements: &BTreeMap<String, ToolRequirement>,
    parent_tool_id: &str,
) -> Result<VersionSpec, MediaPmError> {
    match dep_spec {
        ConfigVersionSpec::Inherit => {
            let global = global_requirements.get(dep_tool_id).ok_or_else(|| {
                MediaPmError::ConfigValidation {
                    code: "MPM-E002",
                    context: format!("tool \"{parent_tool_id}\" dependency \"{dep_tool_id}\""),
                    detail: format!(
                        "uses \"inherit\" version spec but \"{dep_tool_id}\" \
                         is not configured in the tools section"
                    ),
                    suggestion: format!(
                        "add \"{dep_tool_id}\" to the tools section, or use \"latest\" \
                         or an explicit version spec like {{ \"version\" = \"...\" }}"
                    ),
                }
            })?;
            // Also error if the global tool itself has "inherit" (circular).
            let effective = global.version_spec_value();
            if effective == ConfigVersionSpec::Inherit {
                return Err(MediaPmError::ConfigValidation {
                    code: "MPM-E003",
                    context: format!("tool \"{parent_tool_id}\" dependency \"{dep_tool_id}\""),
                    detail: format!(
                        "has \"inherit\" version_spec but \"{dep_tool_id}\" itself \
                         uses \"inherit\" (circular inherit resolution)"
                    ),
                    suggestion: format!(
                        "set an explicit version for \"{dep_tool_id}\" in the tools section \
                         to break the cycle"
                    ),
                });
            }
            match effective {
                ConfigVersionSpec::Latest => Ok(VersionSpec::Latest),
                ConfigVersionSpec::Exact(fields) => Ok(VersionSpec::Exact(fields)),
                ConfigVersionSpec::Inherit => unreachable!(), // caught above
            }
        }
        ConfigVersionSpec::Latest => Ok(VersionSpec::Latest),
        ConfigVersionSpec::Exact(fields) => Ok(VersionSpec::Exact(fields.clone())),
    }
}

/// Build in-memory index from flat state Vec for O(1) `tool_id` group lookup.
pub(crate) fn index_managed_tools(
    entries: &[ToolRegistryEntry],
) -> HashMap<String, Vec<ToolRegistryEntry>> {
    let mut map: HashMap<String, Vec<ToolRegistryEntry>> = HashMap::new();
    for entry in entries {
        map.entry(entry.tool_id.clone()).or_default().push(entry.clone());
    }
    map
}

/// Decode every desired tool's declared requirement, once.
///
/// The returned map has exactly the keys of `desired_tools`, in the same order,
/// so every later reader — the dependency-key/field validation, the staging
/// choices and [`build_provisioning_entries`] — reads one decoded value per
/// tool instead of decoding the same JSON again.
///
/// A failure is fatal and names the tool. Skipping it would leave a hole that
/// another tool's `"inherit"` dependency then reports as "not configured in the
/// tools section" (`MPM-E002`), naming the depender instead of the declaration
/// that is actually wrong.
///
/// # Errors
///
/// [`MediaPmError::ConfigValidation`] (`MPM-E004`) naming the tool whose
/// requirement does not decode. A value that does not deserialize is a config
/// parse failure, the same code the catalogue assigns at document load.
fn decode_tool_requirements(
    desired_tools: &BTreeMap<String, serde_json::Value>,
) -> Result<BTreeMap<String, ToolRequirement>, MediaPmError> {
    let mut decoded: BTreeMap<String, ToolRequirement> = BTreeMap::new();
    for (tool_id, tool_value) in desired_tools {
        let requirement =
            serde_json::from_value::<ToolRequirement>(tool_value.clone()).map_err(|error| {
                MediaPmError::ConfigValidation {
                    code: "MPM-E004",
                    context: format!("tool requirement '{tool_id}'"),
                    detail: format!("failed to deserialize: {error}"),
                    suggestion: "check the requirement's fields against the tool configuration \
                                 schema"
                        .to_string(),
                }
            })?;
        decoded.insert(tool_id.clone(), requirement);
    }
    Ok(decoded)
}

/// Build provisioning entries from the decoded desired tools.
///
/// Each explicit tool gets one entry. Each dependency of each tool gets a
/// separate entry with the resolved version spec from the dependency
/// declaration. Dep entries are sorted before explicit entries so they
/// provision first (making dep `canonical_versions` available for composites).
///
/// `decoded_tools` is the map [`decode_tool_requirements`] returned. That one
/// map is both what [`resolve_dep_version_spec`] reads a dependency's
/// `"inherit"` target from and the source of each entry's own requirement, so
/// no value can be read in one place and missed in the other.
///
/// # Errors
///
/// Whatever [`resolve_dep_version_spec`] returns for a dependency's spec
/// (`MPM-E002` for an unconfigured `"inherit"` target, `MPM-E003` for a cycle).
fn build_provisioning_entries(
    decoded_tools: &BTreeMap<String, ToolRequirement>,
) -> Result<Vec<ProvisionEntry>, MediaPmError> {
    let mut explicit_entries: BTreeMap<String, ProvisionEntry> = BTreeMap::new();
    let mut dep_entries: Vec<ProvisionEntry> = Vec::new();

    // The decoded map keys are the desired tool ids in the same order, so the
    // entry order (and therefore the dep-then-explicit dedup) is unchanged.
    for (tool_id, req) in decoded_tools {
        // Explicit entry
        explicit_entries.entry(tool_id.clone()).or_insert_with(|| ProvisionEntry {
            tool_id: tool_id.clone(),
            tool_requirement: req.clone(),
            kind: EntryKind::Explicit,
        });

        // Dependency entries — one per dep, with resolved version spec
        for (dep_id, dep_spec) in req.dependencies_map() {
            let resolved_spec = resolve_dep_version_spec(dep_spec, dep_id, decoded_tools, tool_id)?;
            let mut dep_req = decoded_tools.get(dep_id).cloned().unwrap_or_default();
            dep_req.version_spec = match resolved_spec {
                VersionSpec::Latest => mediapm_utils::Value::Raw::Stated(ConfigVersionSpec::Latest),
                VersionSpec::Exact(fields) => {
                    mediapm_utils::Value::Raw::Stated(ConfigVersionSpec::Exact(fields))
                }
            };
            dep_req.dependencies = mediapm_utils::Value::Raw::Stated(BTreeMap::new());
            dep_entries.push(ProvisionEntry {
                tool_id: dep_id.clone(),
                tool_requirement: dep_req,
                kind: EntryKind::Dep,
            });
        }
    }

    // Dep entries first (provision deps before dependents), then explicit.
    // Keyed dedup: dep entries have precedence over explicit entries
    // (dep version specs are resolved via resolve_dep_version_spec).
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    let mut all_entries: Vec<ProvisionEntry> = dep_entries;
    all_entries.extend(explicit_entries.into_values());
    let mut deduped: Vec<ProvisionEntry> = Vec::with_capacity(all_entries.len());
    for entry in all_entries {
        // Key by (tool_id, serialized version_spec) for deterministic dedup.
        let key = format!(
            "{}:{}",
            entry.tool_id,
            serde_json::to_string(&entry.tool_requirement.version_spec).unwrap_or_default()
        );
        if let Some(&idx) = seen.get(&key) {
            // Dep entries come first in the vec; if the existing entry is
            // a dep and this is explicit, skip the explicit one.
            if matches!(entry.kind, EntryKind::Explicit)
                && matches!(deduped[idx].kind, EntryKind::Dep)
            {
                continue;
            }
            // Otherwise replace (dep replaces dep, explicit replaces explicit)
            deduped[idx] = entry;
        } else {
            seen.insert(key, deduped.len());
            deduped.push(entry);
        }
    }

    Ok(deduped)
}

/// Build composite `canonical_version` from bare version and same-step dep
/// version pairs. Dep identifiers are bare `dep_ids` (not `PKeys`), sorted
/// alphabetically for determinism.
///
/// Format: `<bare>;<dep_id_1>:<dep_ver_1>;<dep_id_2>:<dep_ver_2>;...`
fn composite_canonical_version(bare: &str, dep_versions: &[(&str, &str)]) -> String {
    if dep_versions.is_empty() {
        return bare.to_string();
    }
    let mut sorted: Vec<(&str, &str)> = dep_versions.to_vec();
    sorted.sort_by(|a, b| a.0.cmp(b.0));
    let suffix: String = sorted.iter().fold(String::new(), |mut acc, (dep_id, ver)| {
        let _ = write!(acc, ";{dep_id}:{ver}");
        acc
    });
    format!("{bare}{suffix}")
}

/// Collect same-step `dep_ids` for a given entry (returns bare `dep_ids`).
///
/// A dependency carrying both roles contributes its same-step role.
fn collect_same_step_dep_ids(
    tool_id: &str,
    tool_req: &ToolRequirement,
    known_dep_type: fn(&str, &str) -> Option<DependencyTypes>,
) -> Vec<String> {
    tool_req
        .dependencies_map()
        .keys()
        .filter_map(|dep_id| {
            if !known_dep_type(tool_id, dep_id).is_some_and(DependencyTypes::contains_same_step) {
                return None;
            }
            Some(dep_id.clone())
        })
        .collect()
}

/// Extract a tool's own version segment from a possibly-composite
/// `canonical_version`.
///
/// Composite format is `<bare>;<dep_id>:<dep_ver>;...`; bare versions never
/// contain `;`. Dependencies are **direct-only and non-transitive**: a
/// composite segment must reference a dep's OWN version segment, never the
/// dep's composite — nesting a composite inside another would create a
/// transitive cascade (a dep's deps would leak into the requester's
/// identity).
#[must_use]
fn own_version_segment(canonical: &str) -> &str {
    canonical.split(';').next().unwrap_or(canonical)
}

/// Inline direct same-step dependency payload maps into a requester's content
/// map under `deps/<dep_id>/<key>`.
///
/// Dependencies are **direct-only and non-transitive**: each dep's OWN payload
/// keys are copied under the dep's bare mediapm tool id, and a dep's own
/// inlined `deps/...` entries are never re-inlined — `deps/` never nests.
/// Deps absent from `dep_own_maps` (no published map) contribute nothing.
///
/// Returns the inlined key → hash entries; the requester's own keys are not
/// touched. The `known_dep_type` parameter mirrors
/// [`collect_same_step_dep_ids`] and is injectable for tests.
fn inline_same_step_deps(
    tool_id: &str,
    tool_req: &ToolRequirement,
    dep_own_maps: &BTreeMap<String, BTreeMap<String, String>>,
    known_dep_type: fn(&str, &str) -> Option<DependencyTypes>,
) -> BTreeMap<String, String> {
    let mut inlined = BTreeMap::new();
    for dep_id in collect_same_step_dep_ids(tool_id, tool_req, known_dep_type) {
        let Some(own_map) = dep_own_maps.get(&dep_id) else {
            continue; // dep published no map this pass — nothing to inline
        };
        for (key, hash) in own_map {
            // Own maps are pre-inline by construction; defensively skip any
            // residual `deps/` prefix so inlined entries never nest
            // (non-transitive invariant).
            if key.starts_with("deps/") {
                continue;
            }
            inlined.insert(format!("deps/{dep_id}/{key}"), hash.clone());
        }
    }
    inlined
}

/// Strip `deps/`-prefixed keys from a content map, recovering a tool's own
/// (pre-inline) payload map.
///
/// Used to reconstruct own maps for deps that were skipped on a re-sync: the
/// generated doc runtime carries inlined `deps/...` entries, but only the
/// dep's own payload keys may be re-inlined into a requester.
#[must_use]
fn strip_inlined_deps_keys(content_map: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    content_map
        .iter()
        .filter(|(key, _)| !key.starts_with("deps/"))
        .map(|(key, hash)| (key.clone(), hash.clone()))
        .collect()
}

/// Compute `canonical_version` for persistence, including same-step dep versions.
///
/// The canonical version stored in [`ToolRegistryEntry`] is a composite of the
/// bare provider-resolved version and same-step dependency versions. This
/// ensures skip detection works correctly — when a same-step dep version
/// changes, the composite changes and triggers re-provisioning.
///
/// `dep_segments` maps a same-step `dep_id` to the bare version that dep
/// published through the provisioning pool (see `provision_entry`). A dep with
/// no published segment contributes no segment here. For tools without
/// same-step deps, returns the bare version unchanged.
///
/// Dependency versions are **non-transitive**: each `dep_id:dep_ver` segment
/// carries the dep's OWN version segment (via [`own_version_segment`]), never
/// the dep's full composite — so even a caller that passes a composite segment
/// cannot nest it transitively.
pub(crate) fn compute_composite_canonical_version(
    bare: &str,
    tool_id: &str,
    tool_req: &ToolRequirement,
    dep_segments: &BTreeMap<String, String>,
) -> String {
    let same_step_deps = collect_same_step_dep_ids(
        tool_id,
        tool_req,
        crate::tools::dependency::known_dependency_type,
    );
    let dep_versions: Vec<(&str, &str)> = same_step_deps
        .iter()
        .filter_map(|dep_id| {
            let version = dep_segments.get(dep_id)?;
            // Non-transitive: reference the dep's OWN version segment even if
            // a caller passed a composite, so a dep's deps never leak
            // transitively into the requester.
            Some((dep_id.as_str(), own_version_segment(version)))
        })
        .collect();
    composite_canonical_version(bare, &dep_versions)
}

/// Build same-step dep version segments from stored live state, for the
/// post-sync "requires sync" check in `service.rs`.
///
/// The provisioning pool publishes dep versions through its gates at resolve
/// time; this check instead reads the deps' last-synced entries from
/// `live_state`, because it compares the stored composite against a
/// freshly-resolved own version without running a new provisioning pool. A dep
/// with no active entry (empty content map or spec mismatch) contributes no
/// segment, matching the pool's ungated fallthrough.
pub(crate) fn dep_segments_from_live_state(
    tool_id: &str,
    tool_req: &ToolRequirement,
    live_state: &HashMap<String, Vec<ToolRegistryEntry>>,
) -> BTreeMap<String, String> {
    let mut segments = BTreeMap::new();
    for dep_id in collect_same_step_dep_ids(
        tool_id,
        tool_req,
        crate::tools::dependency::known_dependency_type,
    ) {
        let Some(dep_group) = live_state.get(dep_id.as_str()) else {
            continue;
        };
        let Some(dep_req) = tool_req.dependencies_map().get(&dep_id) else {
            continue;
        };
        // Find the active entry for this dep. Inherit/Latest match any active
        // entry (the dep was resolved earlier in the pass); Exact verifies
        // against the spec via `spec_matches_entry`.
        let matched = dep_group.iter().find(|e| {
            if e.content_map_hash.is_empty() {
                return false;
            }
            match dep_req {
                ConfigVersionSpec::Inherit | ConfigVersionSpec::Latest => true,
                ConfigVersionSpec::Exact(fields) => spec_matches_entry(
                    &VersionSpec::Exact(fields.clone()),
                    e.resolved_tag.as_deref(),
                    e.resolved_version.as_deref(),
                    e.resolved_vcs_hash.as_deref(),
                ),
            }
        });
        if let Some(matched) = matched {
            segments.insert(
                dep_id.clone(),
                own_version_segment(&matched.canonical_version).to_string(),
            );
        }
    }
    segments
}

/// Resolve the generated-document entry a tool is currently deployed as.
///
/// The deployment record decides, because key order cannot: `ffmpeg@<a>` and
/// `ffmpeg@<b>` are the same bare id, so only state knows which one the last
/// sync wrote. When state names a key the document holds, that entry is the
/// answer — which is also how a tool with no content-map hash resolves, since
/// its record has no content-map hash and therefore names the bare id.
///
/// The document-only rules remain as the fallback for a document with no
/// deployment record (a document written before state tracked it) and for a
/// deployment whose key the document no longer holds: the non-empty content map
/// first, then any name match.
#[must_use]
pub fn find_active_tool_spec<'a>(
    doc: &'a NickelDocument,
    deployments: &ToolDeployments,
    tool_name: &str,
) -> Option<(&'a String, &'a ToolSpec)> {
    let matches_tool = |spec: &ToolSpec, key: &str| -> bool {
        key == tool_name
            || spec.name == tool_name
            || managed_tool_logical_id(&spec.name) == tool_name
            || managed_tool_logical_id(key) == tool_name
    };
    if let Some(active) = deployments.active_key(tool_name) {
        if let Some((key, spec)) = doc.tools.value().get_key_value(active)
            && matches_tool(spec, key)
        {
            return Some((key, spec));
        }
        // Legacy migration: the deployment record now names a prefixed key, but
        // the document may still carry the pre-migration unprefixed key for the
        // same deployment.
        if let Some(legacy) = legacy_tool_key_from_prefixed(active)
            && let Some((key, spec)) = doc.tools.value().get_key_value(legacy.as_str())
            && matches_tool(spec, key)
        {
            return Some((key, spec));
        }
    }
    let mut fallback: Option<(&'a String, &'a ToolSpec)> = None;
    let mut legacy_fallback: Option<(&'a String, &'a ToolSpec)> = None;
    for (key, spec) in doc.tools.value() {
        if !matches_tool(spec, key) {
            continue;
        }
        let is_prefixed = key.starts_with(MEDIAPM_TOOL_NAMESPACE);
        if !spec.runtime.value().content_map.value().is_empty() {
            if is_prefixed {
                return Some((key, spec));
            }
            if fallback.is_none() {
                fallback = Some((key, spec));
            }
            continue;
        }
        if is_prefixed && fallback.is_none() {
            fallback = Some((key, spec));
        } else if legacy_fallback.is_none() {
            legacy_fallback = Some((key, spec));
        }
    }
    fallback.or(legacy_fallback)
}

/// Empty the content maps of every generated-document key for `tool_id` except
/// `live_key`.
///
/// A keyed entry whose map is non-empty answers a document-only resolution, so
/// leaving a superseded key populated is what makes two keys for one tool look
/// live. The maps are cleared rather than the entries removed: the entry keeps
/// its spec for display, and the retain pass keeps the entry resolvable by its
/// exact key for cached steps that still reference it.
fn clear_superseded_content_maps(
    generated_doc: &mut NickelDocument,
    tool_id: &str,
    live_key: &str,
) -> usize {
    let legacy_prefix = format!("{tool_id}@");
    let prefixed = format!("{MEDIAPM_TOOL_NAMESPACE}.{tool_id}");
    let prefixed_prefix = format!("{prefixed}@");
    let keys: Vec<String> = generated_doc.tools.value().keys().cloned().collect();
    let stale: Vec<String> = keys
        .iter()
        .filter(|key| {
            let k = key.as_str();
            k != live_key
                && (k == tool_id
                    || k.starts_with(&legacy_prefix)
                    || k == prefixed
                    || k.starts_with(&prefixed_prefix))
        })
        .cloned()
        .collect();
    let mut cleared = 0usize;
    for key in &stale {
        let is_prefixed = key.starts_with(MEDIAPM_TOOL_NAMESPACE);
        if !is_prefixed {
            // Legacy migration (R38): empty an unprefixed entry only when it
            // describes the same deployment as a prefixed one. An unprefixed
            // entry that is the sole representative of its deployment keeps its
            // content map; referenced/unreferenced retention is handled by
            // workflow reconciliation.
            let legacy_hash = generated_doc
                .tools
                .value()
                .get(key)
                .map(|spec| content_map_hash(spec.runtime.value().content_map.value()))
                .unwrap_or_default();
            let has_prefixed_same_deployment = keys.iter().any(|other| {
                if !other.starts_with(MEDIAPM_TOOL_NAMESPACE) {
                    return false;
                }
                if managed_tool_logical_id(other) != tool_id {
                    return false;
                }
                let prefixed_hash = generated_doc
                    .tools
                    .value()
                    .get(other)
                    .map(|spec| content_map_hash(spec.runtime.value().content_map.value()))
                    .unwrap_or_default();
                !prefixed_hash.is_empty() && prefixed_hash == legacy_hash
            });
            if !has_prefixed_same_deployment {
                continue;
            }
        }
        if let Some(spec) = generated_doc.tools.value_mut().get_mut(key) {
            if spec.runtime.value().content_map.value().is_empty() {
                // Keep the historical "stale sibling seen" count stable for
                // already-empty superseded entries.
                cleared += 1;
            } else {
                spec.runtime.value_mut().content_map.value_mut().clear();
                // T2: preserve the mutation when the runtime wrapper was Default.
                if spec.runtime.is_default() {
                    spec.runtime = spec.runtime.clone().materialized();
                }
                cleared += 1;
            }
        }
    }
    cleared
}

fn clear_all_superseded_content_maps(
    generated_doc: &mut NickelDocument,
    deployments: &ToolDeployments,
    tool_ids: impl IntoIterator<Item = String>,
) -> usize {
    let mut cleared = 0usize;
    let mut seen = BTreeSet::new();
    for tool_id in tool_ids {
        if !seen.insert(tool_id.clone()) {
            continue;
        }
        // Resolve the live key through the deployment-aware active spec, not
        // `active_spec_key`: a stale bare key present in the document would
        // short-circuit `active_spec_key` before deployments are consulted,
        // causing the live hashed key's content map to be cleared instead.
        let live_key = find_active_tool_spec(generated_doc, deployments, &tool_id)
            .map_or_else(|| tool_id.clone(), |(key, _spec)| key.clone());
        cleared += clear_superseded_content_maps(generated_doc, &tool_id, &live_key);
    }
    cleared
}

/// Opens (or creates) the workspace-scoped persistent CAS store used for tool payloads.
pub(crate) async fn open_workspace_cas_store(
    paths: &MediaPmPaths,
) -> Result<Arc<FileSystemCas>, MediaPmError> {
    let workspace_cas_root = resolve_conductor_cas_root(paths);
    std::fs::create_dir_all(&workspace_cas_root).map_err(|source| MediaPmError::Io {
        operation: "create workspace CAS store directory".to_string(),
        path: workspace_cas_root.clone(),
        source,
    })?;
    let workspace_cas = FileSystemCas::open_with_options(
        &workspace_cas_root,
        &mediapm_cas::CasOpenOptions {
            maintenance_cursor_schema_file: Some(
                paths.conductor_schemas_dir.join("cas-maintenance").join("v1.schema.json"),
            ),
            ..mediapm_cas::CasOpenOptions::default()
        },
    )
    .await
    .map_err(|source| MediaPmError::Workflow(format!("open workspace CAS store: {source}")))?;
    Ok(Arc::new(workspace_cas))
}

/// Ends a bar with the status the work it watched earned.
///
/// Warnings present means `finish_warning()` (a yellow `[W]`), an empty list
/// means `finish_success()` (green `[S]`). Work that carried a notice is not
/// clean work, so the bar must not report green for it — the ending is the
/// reader's in-flight signal, on the screen below the tool rows, that something
/// was left un-done. Both the overall bar and the `[prn]` prune bar end here:
/// the sweep's warnings are a subset of the run's, and a bar painted green over
/// a directory that survived its own removal would contradict the summary.
///
/// The list is this phase's own observations, and the library sync copies it into
/// the run summary's `warnings`. So the bar, the summary icon and the exit status
/// agree: a run whose only notice was a tool-phase one — a fetch whose first
/// candidate failed and a later one served it, a payload directory that survived
/// its own removal — ends yellow, `[W]`, and with the warning status.
///
/// One function rather than the branch at its call sites so both endings are
/// assertable: the sync path that reaches them needs a mocked provisioning
/// chain, while this rule needs only a warning list.
fn finish_bar_with_warnings(bar: &dyn ProgressBarApi, warnings: &[String]) {
    if warnings.is_empty() {
        bar.finish_success();
    } else {
        bar.finish_warning();
    }
}

/// The two policy booleans `mediapm.ncl` owns, read at its boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MediapmSecretPolicy {
    /// Whether keyed derivation is allowed.
    pub use_secret: bool,
    /// Whether generated format and entropy checks apply.
    pub require_generated_format: bool,
}

/// The explicit keyed policy test callers hand to [`reconcile_desired_tools`].
///
/// Keeping it at the call site means no test depends on the phase to find a
/// document it never created.
#[cfg(test)]
pub(crate) const TEST_SECRET_POLICY: MediapmSecretPolicy =
    MediapmSecretPolicy { use_secret: true, require_generated_format: true };

/// Builds a resolved runtime for tests that call
/// [`reconcile_desired_tools_until`] with specific settings.
///
/// Mediapm-only settings keep their defaults: a test that asserts they never
/// reach the conductor document sets them on the returned value itself.
#[cfg(test)]
pub(crate) fn runtime_with(
    secret_policy: MediapmSecretPolicy,
    platform_inherited_env_vars: PlatformInheritedEnvVars,
    payload_staging: PayloadStaging,
    step_outputs: crate::config::RuntimeStepOutputConfig,
) -> MediaRuntimeStorage {
    MediaRuntimeStorage {
        materialization: crate::config::RuntimeMaterializationConfig::default(),
        conductor: mediapm_conductor::config::RuntimeConductorConfig {
            environment: mediapm_conductor::config::RuntimePlatformEnvConfig {
                platform_inherited_env_vars: mediapm_utils::Value::Resolved::Explicit(
                    platform_inherited_env_vars,
                ),
            },
            provisioned_tools: mediapm_conductor::config::RuntimeConductorProvisionedToolsConfig {
                payload_staging_strategy: mediapm_utils::Value::Resolved::Explicit(payload_staging),
                ..Default::default()
            },
            instance_key_secret: mediapm_conductor::config::InstanceKeySecretConfig {
                use_secret: mediapm_utils::Value::Resolved::Explicit(secret_policy.use_secret),
                require_generated_format: mediapm_utils::Value::Resolved::Explicit(
                    secret_policy.require_generated_format,
                ),
            },
            step_outputs,
            ..Default::default()
        },
        ..Default::default()
    }
}

/// Records every conductor-owned runtime setting on the generated document.
///
/// The generated document is machine-owned, so it states the effective policy
/// in full, defaults included: a reader must not have to know this build's
/// defaults to know what the workspace asked for, and an older generated value
/// must not survive into the next boot. Mediapm-only settings are left out on
/// purpose -- they belong to `mediapm.ncl`, and this document is the
/// conductor's own input.
///
/// Conductor-owned runtime paths are stamped explicitly: an explicit value is
/// preserved as-is, and a defaulted value is resolved to the effective path
/// relative to the outermost conductor config directory (portable, no host-path
/// leak when trees share a root).
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] when the resolved step-outputs path
/// cannot be spelled in the text document.
pub(crate) fn stamp_conductor_runtime(
    document: &mut NickelDocument,
    runtime: &MediaRuntimeStorage,
    paths: &MediaPmPaths,
) -> Result<(), MediaPmError> {
    let config_dir = conductor_config_base_dir(paths);
    let step_outputs = effective_step_outputs_path(
        &runtime.paths.conductor_step_outputs_dir,
        &config_dir,
        &paths.runtime_root,
    );
    let _step_outputs = step_outputs.to_str().ok_or_else(|| {
        MediaPmError::Workflow(format!(
            "step outputs path {} is not valid UTF-8 and cannot be written to the conductor \
             document",
            step_outputs.display()
        ))
    })?;
    let p = &runtime.paths;
    document.runtime = mediapm_utils::Value::Resolved::Explicit(
        mediapm_conductor::config::ConductorRuntimeConfig {
            cas: runtime.cas.clone(),
            conductor: runtime.conductor.clone(),
            paths: mediapm_conductor::config::RuntimePathsConfig {
                cas_store_dir: mediapm_utils::Value::Resolved::Explicit(effective_config_path(
                    &p.cas_store_dir,
                    &config_dir,
                    &paths.cas_store_dir,
                )),
                conductor_cache_dir: mediapm_utils::Value::Resolved::Explicit(
                    effective_config_path(
                        &p.conductor_cache_dir,
                        &config_dir,
                        &paths.conductor_cache_dir,
                    ),
                ),
                conductor_config_file: mediapm_utils::Value::Resolved::Explicit(
                    effective_config_path(
                        &p.conductor_config_file,
                        &config_dir,
                        &paths.conductor_user_ncl,
                    ),
                ),
                conductor_dir: mediapm_utils::Value::Resolved::Explicit(paths.runtime_root.clone()),
                conductor_env_example_file: mediapm_utils::Value::Resolved::Explicit(
                    effective_config_path(
                        &p.conductor_env_example_file,
                        &config_dir,
                        &paths.env_example_file,
                    ),
                ),
                conductor_env_file: mediapm_utils::Value::Resolved::Explicit(
                    effective_config_path(&p.conductor_env_file, &config_dir, &paths.env_file),
                ),
                conductor_gitignore_file: mediapm_utils::Value::Resolved::Explicit(
                    effective_config_path(
                        &p.conductor_gitignore_file,
                        &config_dir,
                        &paths.gitignore_file,
                    ),
                ),
                conductor_provisioned_tools_dir: mediapm_utils::Value::Resolved::Explicit(
                    effective_config_path(
                        &p.conductor_provisioned_tools_dir,
                        &config_dir,
                        &paths.tools_dir,
                    ),
                ),
                conductor_schemas_dir: mediapm_utils::Value::Resolved::Explicit(
                    effective_config_path(
                        &p.conductor_schemas_dir,
                        &config_dir,
                        &paths.conductor_schemas_dir,
                    ),
                ),
                conductor_state_config_file: mediapm_utils::Value::Resolved::Explicit(
                    effective_config_path(
                        &p.conductor_state_config_file,
                        &config_dir,
                        &paths.conductor_state_config,
                    ),
                ),
                conductor_step_outputs_dir: mediapm_utils::Value::Resolved::Explicit(
                    effective_config_path(
                        &p.conductor_step_outputs_dir,
                        &config_dir,
                        &paths.step_outputs_dir,
                    ),
                ),
            },
        },
    );
    Ok(())
}

/// Resolves the step-outputs directory a document setting stands for.
///
/// An explicit path is preserved as-is. A defaulted setting means
/// `<conductor dir>/outputs`, which is written relative to that same config
/// directory so the generated document names no host path unless the two trees
/// share none.
fn effective_step_outputs_path(
    stated: &mediapm_utils::Value::Resolved<PathBuf>,
    config_dir: &Path,
    conductor_dir: &Path,
) -> PathBuf {
    if stated.is_explicit() {
        stated.value().clone()
    } else {
        relative_path_from(config_dir, &conductor_dir.join("outputs"))
    }
}

/// Resolves a conductor-owned config path for stamping into the generated
/// document.
///
/// An explicit value is preserved as-is. A defaulted value is expressed
/// relative to the outermost conductor config directory so the generated
/// document stays portable while still naming the effective path.
fn effective_config_path(
    stated: &mediapm_utils::Value::Resolved<PathBuf>,
    config_dir: &Path,
    effective: &Path,
) -> PathBuf {
    if stated.is_explicit() {
        stated.value().clone()
    } else {
        relative_path_from(config_dir, effective)
    }
}

/// Expresses `target` relative to `base` when they share a root.
///
/// A differing Windows drive or verbatim prefix leaves no relative path, so the
/// target is returned absolute -- a valid spelling in the document, not a
/// fallback. Prefix comparison is `Component` equality, which compares a drive
/// letter case-sensitively (`C:` differs from `c:`) and a verbatim prefix by its
/// exact text; a same-drive-different-case base therefore also yields the
/// absolute target. That branch is Windows-only and `Component::Prefix` cannot
/// be constructed on other hosts, so it is documented rather than tested here.
/// An empty result (the two paths are equal) becomes `.`, because the empty
/// string is the document's "omitted" sentinel.
pub(crate) fn relative_path_from(base: &Path, target: &Path) -> PathBuf {
    use std::path::Component;

    let base_components: Vec<Component<'_>> = base.components().collect();
    let target_components: Vec<Component<'_>> = target.components().collect();
    if let (Some(Component::Prefix(base_prefix)), Some(Component::Prefix(target_prefix))) =
        (base_components.first(), target_components.first())
        && base_prefix != target_prefix
    {
        return target.to_path_buf();
    }
    let common = base_components
        .iter()
        .zip(&target_components)
        .take_while(|(base_component, target_component)| base_component == target_component)
        .count();
    let mut relative = PathBuf::new();
    for _ in common..base_components.len() {
        relative.push("..");
    }
    for component in &target_components[common..] {
        relative.push(component.as_os_str());
    }
    if relative.as_os_str().is_empty() { PathBuf::from(".") } else { relative }
}

/// Writes the full conductor-owned runtime into the generated document.
///
/// The conductor boot merges user and generated documents; refreshing the
/// generated half first makes the user-owned `mediapm.ncl` authoritative over
/// every runtime setting, not only the ones this build happens to default
/// differently.
///
/// This refreshes a document that already exists: boot never creates the
/// optional generated document, so the first sync's write is the creation path
/// and stamps the runtime itself.
///
/// # Errors
///
/// Returns a document I/O or encode error when the generated file cannot be
/// read or written.
pub(crate) fn mirror_runtime_into_generated_document(
    paths: &MediaPmPaths,
    runtime: &MediaRuntimeStorage,
) -> Result<(), MediaPmError> {
    let mut document = load_conductor_generated_document(paths)?;
    stamp_conductor_runtime(&mut document, runtime, paths)?;
    save_conductor_generated_document(paths, &mut document)
}

/// Records mediapm's effective step-output policy on a generated document.
///
/// The conductor's resolved runtime config owns the effective settings at run
/// time, so the generated half must carry mediapm's effective policy before a
/// boot; the user document stays authoritative for its own edits.
pub(crate) fn stamp_step_output_policy(
    document: &mut NickelDocument,
    policy: &crate::config::RuntimeStepOutputConfig,
) {
    document.runtime.value_mut().conductor.step_outputs =
        mediapm_conductor::config::StepOutputPolicy {
            enabled: policy.enabled,
            retention_seconds: policy.retention_seconds,
        };
    // T2: preserve the mutation when the top-level runtime wrapper was Default.
    if document.runtime.is_default() {
        document.runtime = document.runtime.clone().materialized();
    }
}

/// Runs the full tool-reconciliation cycle for the current workspace.
///
/// This phase owns no progress terminal and builds no screen: every bar it
/// registers belongs to `progress_group`, which the caller derives from the
/// sync's single terminal. A phase that built its own terminal would give one
/// sync two draw targets, which is the defect this contract removes.
///
/// # Arguments
///
/// - `progress_group`: the live screen every bar of this phase is added to.
/// - `secret_policy`: the policy already resolved from `mediapm.ncl` by the
///   caller. The phase mirrors it into the generated document; it never reads
///   the user document itself.
/// - `overall_bar`: the caller's pinned `"syncing tools"` overall bar. When
///   supplied it becomes the phase's own progress bar and the phase sets its
///   total; when absent the phase registers a child bar on `progress_group`
///   instead (the shape the in-file tests' recording screens drive).
/// - `library_payload_staging`: the strategy the library states for a payload no
///   tool overrides. The phase records it on the generated document and never
///   overrides it with a strategy of its own; the per-tool choices come from
///   `desired_tools`.
///
/// The caller joins the screen afterwards: this phase keeps it live for the
/// whole call, including the `[prn]` prune bar it registers after the
/// provisioning loop, so it must not be committed before the call returns.
///
/// The outcome carries only the report: payloads are materialized on demand
/// when a step resolves its tool, and that step holds the provision guard for
/// as long as it executes from the payload, so the pass hands none to its
/// caller.
///
/// This is a test-only wrapper (`#[cfg(test)]`) that supplies the default
/// step-output policy: a test asserting a policy calls
/// [`reconcile_desired_tools_until`] directly. No production path reaches it,
/// so its default is never a conductor run's policy.
///
/// # Errors
///
/// Returns an error when any critical step (document loading, builtin
/// registration, content-map import) fails, when the GitHub credential cannot
/// be read from the auth file, and when a declared tool requirement does not
/// decode: every requirement is decoded once at the top of the pass, naming
/// the tool it cannot read. Non-critical failures are reported as warnings in
/// [`ToolSyncReport`].
#[cfg(test)]
#[expect(
    clippy::too_many_arguments,
    reason = "test-only convenience mirroring the production entrypoint's parameter list"
)]
pub(crate) async fn reconcile_desired_tools(
    workspace_cas: Arc<FileSystemCas>,
    paths: &MediaPmPaths,
    secret_policy: MediapmSecretPolicy,
    desired_tools: &BTreeMap<String, serde_json::Value>,
    platform_inherited_env_vars: &PlatformInheritedEnvVars,
    library_payload_staging: PayloadStaging,
    recheck_override: Option<ToolRecheck>,
    state: &MediaPmState,
    user_cache_dir_override: Option<&Path>,
    self_binary_dir_override: Option<&Path>,
    progress_group: &dyn ProgressScreenApi,
    overall_bar: Option<Arc<dyn ProgressBarApi>>,
) -> Result<ToolSyncOutcome, MediaPmError> {
    let mut runtime = runtime_with(
        secret_policy,
        platform_inherited_env_vars.clone(),
        library_payload_staging,
        crate::config::RuntimeStepOutputConfig::default(),
    );
    if runtime.user_config_dir_override.is_none()
        && let Some(cache_root) = user_cache_dir_override
    {
        runtime.user_config_dir_override = Some(cache_root.join("user-config"));
    }
    reconcile_desired_tools_until(
        workspace_cas,
        paths,
        &runtime,
        desired_tools,
        recheck_override,
        state,
        user_cache_dir_override,
        self_binary_dir_override,
        progress_group,
        overall_bar,
        None,
        CacheTtls::default(),
    )
    .await
}

/// The typed error a spent tools budget produces.
fn tools_phase_timeout(deadline: PhaseDeadline) -> MediaPmError {
    MediaPmError::PhaseTimeout { phase: crate::SyncStep::Tools, budget_secs: deadline.budget_secs }
}

/// Opens the download cache for a short-lived tool-sync phase.
///
/// The phase shuts the cache down before returning, so it does not need the
/// background prune loop. Opening without background avoids an immediate prune
/// pass whose completion the shutdown would wait for. Expired entries are still
/// treated as misses on read.
async fn open_tool_sync_download_cache(
    cache_root: &Path,
    domains: &[mediapm_conductor::cache::CacheDomainConfig],
    verify_strategies: Vec<mediapm_cas::VerifyTriggerStrategy>,
    reconstructed_cache_ttl: std::time::Duration,
) -> Result<ToolDownloadCache, MediaPmError> {
    Cache::open_without_background_with_strategies_and_cache_ttl(
        cache_root,
        domains,
        verify_strategies,
        reconstructed_cache_ttl,
    )
    .await
    .map(ToolDownloadCache::from_cache)
    .map_err(|e| MediaPmError::Workflow(format!("failed to open tool download cache: {e}")))
}

/// The caller's budget bounds the provisioning pool (resolve, fetch, and
/// process): expiring there drops the pool future and returns
/// [`MediaPmError::PhaseTimeout`] naming [`crate::SyncStep::Tools`]. The
/// download cache is always shut down before the timeout is reported, so no
/// expiry path drops an open cache. That shutdown is not deadline-bounded (a
/// dispatched index write cannot be cancelled), so it can extend the overrun
/// past the budget.
///
/// The deadline is checked once more after the shutdown and before any outcome
/// is applied. Everything after that check -- the apply loop, document save,
/// env write, state save, and prune -- runs without a deadline: a pool that
/// succeeded within the budget finishes its writes, because a timeout reported
/// after committed writes would call committed work a failure.
///
/// `runtime` is mediapm's already-resolved runtime storage. The phase stamps
/// every conductor-owned setting from it on the generated document it writes,
/// so the conductor run that follows sees the same values the user document
/// states, even in a workspace whose generated document did not exist at boot.
#[expect(
    clippy::too_many_lines,
    reason = "reconciliation runs the provisioning phase sequence in strict order; splitting would obscure the ordering invariant"
)]
#[expect(
    clippy::too_many_arguments,
    reason = "reconciliation entrypoint; all 12 parameters are distinct required inputs"
)]
pub(crate) async fn reconcile_desired_tools_until(
    workspace_cas: Arc<FileSystemCas>,
    paths: &MediaPmPaths,
    runtime: &MediaRuntimeStorage,
    desired_tools: &BTreeMap<String, serde_json::Value>,
    recheck_override: Option<ToolRecheck>,
    state: &MediaPmState,
    user_cache_dir_override: Option<&Path>,
    self_binary_dir_override: Option<&Path>,
    progress_group: &dyn ProgressScreenApi,
    overall_bar: Option<Arc<dyn ProgressBarApi>>,
    deadline: Option<PhaseDeadline>,
    cache_ttls: CacheTtls,
) -> Result<ToolSyncOutcome, MediaPmError> {
    // A budget already spent before the phase starts is reported before any
    // work: nothing is open yet to shut down, and the phase could only render
    // a bar it would immediately abandon. The caller's overall row is already
    // on screen, though, so this phase finishes it red before returning rather
    // than leaving it active forever behind a joined screen.
    if let Some(deadline) = deadline
        && deadline.expired()
    {
        if let Some(bar) = overall_bar.as_ref() {
            bar.finish_error();
        }
        return Err(tools_phase_timeout(deadline));
    }

    let mut report = ToolSyncReport::default();
    let deployments = ToolDeployments::from_records(&state.managed_tools);

    // Load the GitHub credential once for the whole sync: every provider
    // request in this pass shares it, and a malformed auth file must fail the
    // sync loudly instead of silently falling back to anonymous requests.
    let github_credential =
        crate::auth::github::credentials(&paths.auth_file).map_err(|error| {
            MediaPmError::Workflow(format!(
                "reading the GitHub credential from {}: {error}",
                paths.auth_file.display()
            ))
        })?;
    // One auth value per sync: every request records its outcome here, so a
    // rejected credential produces one warning however many requests failed.
    let github_auth =
        github_credential.as_ref().map(|credential| GitHubAuth::new(&credential.token));

    // Decode every declared requirement once. Everything below reads this map —
    // the validation loop, the staging choices and the provisioning entries —
    // so no reader decodes the same JSON value again.
    let decoded_tools = decode_tool_requirements(desired_tools)?;

    // Validate all dependency keys before any provisioning begins.
    // Fail-fast with MPM-E001 if any tool has an unrecognized dependency key.
    //
    // The dependency keys come from the decoded requirement. The field rules
    // read the same iteration's raw declaration instead, because serde fills
    // defaults and a decoded `ToolRequirement` cannot tell an absent field from
    // one set to its default. `decode_tool_requirements` preserves both the key
    // set and the key order of `desired_tools`, so the two maps zip tool by
    // tool.
    for ((tool_id, declaration), (_, requirement)) in desired_tools.iter().zip(&decoded_tools) {
        crate::tools::dependency::validate_dependency_keys(
            tool_id,
            requirement.dependencies_map(),
        )?;
        crate::tools::dependency::validate_tool_requirement_fields(tool_id, declaration)?;
    }

    // The staging each tool asks for, keyed by mediapm tool id, because the
    // generated document records one strategy for the whole library and this
    // map is what lets `stamp_payload_staging` write a tool's own choice instead
    // of overriding every tool with that default. A tool whose requirement
    // states none keeps `inherit`, which is what leaves the library default in
    // force for it.
    let tool_staging_choices: BTreeMap<String, ConfigPayloadStaging> = decoded_tools
        .iter()
        .map(|(tool_id, requirement)| {
            (
                tool_id.clone(),
                requirement
                    .payload_staging
                    .clone()
                    .resolve(mediapm_conductor::ConfigPayloadStaging::default)
                    .into_value(),
            )
        })
        .collect();

    // 1. Load or create generated document.
    let mut generated_doc = load_conductor_generated_document(paths)?;

    // The caller resolved `mediapm.ncl` once. Mirroring the whole conductor-
    // owned runtime into the generated half means the next boot cannot pick up
    // a stale value from a document this run is about to replace, and every
    // setting is stated explicitly, defaults included.
    stamp_conductor_runtime(&mut generated_doc, runtime, paths)?;

    // 1a. Generate the user-owned conductor document when missing, then load
    //     it, rejecting reserved-namespace collisions (two-file model,
    //     condition 2). The generated default is the minimal schema-valid
    //     document, and an existing document is never rewritten. The user doc
    //     is never a reconcile save target — manual tools belong there and are
    //     merged by the conductor at load time.
    ensure_conductor_user_document(paths)?;
    load_conductor_user_document(paths)?;

    // 2. Register missing builtin tool definitions and config stubs.
    register_missing_builtin_tools(&mut generated_doc);
    // D17/D18: impure comes from registry/builtin spec defaults; no mediapm
    // patching pass. User overrides are applied per tool during provisioning.

    // 3. Provision desired tools: download payloads, import to CAS, build
    //    content maps and tool specs.

    // Resolve the tool download cache root and its two domain configs.
    // Ensure user-scope cache/config layout and resolve the cache root.
    let global_paths = crate::global::ensure_global_directory_layout_with_overrides(
        user_cache_dir_override,
        runtime.user_config_dir_override.as_deref(),
    )
    .map_err(|e| MediaPmError::Workflow(e.to_string()))?;
    let cache_root = global_paths.user_cache_dir;
    let content_domain = cache_ttls.content_domain();
    let metadata_domain = cache_ttls.metadata_domain();

    // Build provisioning entries and in-memory live state index for
    // O(1) skip checking across entries. Must happen before the progress
    // bar setup since the bar total uses entries.len().
    let entries = build_provisioning_entries(&decoded_tools)?;
    let mut live_state = index_managed_tools(&state.managed_tools);

    // Open the download cache after the last fallible step before it and
    // before the progress bar: a `?` once the bar exists would park an
    // unfinished yellow row instead of a red `[F]` one, and every statement
    // from here to the shutdown below — bar setup, dependency edges, the
    // pool's captured failure — is infallible, so every exit that holds a
    // handle still passes through that shutdown.
    let (verify_strategies, reconstructed_cache_ttl) = runtime.cas_open_policy();
    let cache = open_tool_sync_download_cache(
        &cache_root,
        &[content_domain, metadata_domain],
        verify_strategies,
        reconstructed_cache_ttl,
    )
    .await?;

    // Progress bar for the per-tool provisioning loop.
    let total_tools = entries.len() as u64;

    // The pinned overall bar, when the caller has one, is this phase's own
    // progress bar: `set_total` mirrors the overall-bar contract of
    // `materializer::sync_hierarchy` and `RunWorkflowOptions`. Without one the
    // phase takes a child bar on the caller's screen, keeping the bar visible
    // to whichever screen is driving the sync.
    let pb: Arc<dyn ProgressBarApi> = match overall_bar {
        Some(bar) => {
            bar.set_total(total_tools);
            bar
        }
        None => progress_group.add_bar(total_tools, "syncing tools"),
    };
    // The overall bar animates while the sync runs (Task 6); its
    // `finish_*` transition parks the row.
    pb.set_animating(true);
    // Exactly one advancement path: every entry-termination route below goes
    // through this counter, never a raw `advance` on `pb`.
    let progress = Arc::new(OverallProgress::new(&pb));

    let mut pruned_tools: usize = 0;

    // Build the pool's dependency edges. Each tool id maps to its FIRST
    // entries-order index (dedup keeps dep entries first), and a job's
    // `same_step_deps` are the pool indices of its same-step deps resolved
    // through that first-match rule. A same-step dep with no pool job
    // contributes no edge (ungated), matching the old live-state fallthrough.
    //
    // Structural safety notes (no config can violate these today):
    // - Edges always point from a later (explicit) index to an earlier
    //   (auto-vivified dep) index, so the pool graph is index-decreasing and
    //   therefore acyclic — no deadlock is possible, even sequentially. This,
    //   not any config check, is what makes cycle detection unnecessary
    //   (MPM-E003 covers circular `inherit` only).
    // - First-match means that if two requirers declared the same dep id with
    //   DIFFERENT version specs, dedup would keep both entries but the second
    //   requirer would fold the first requirer's dep version into its
    //   composite. No registry pair allows this today (only yt-dlp has
    //   same-step deps, with unique keys).
    // - A same-step dep with an EMPTY content map publishes a bare version,
    //   while the service-side comparison skips empty-content-map entries —
    //   such a dep would make sync-time and check-time composites diverge
    //   (perpetual `requires sync`). No registry same-step dep lacks a
    //   payload today (ffmpeg/deno fetch binaries).
    let mut dep_indices: BTreeMap<String, usize> = BTreeMap::new();
    for (idx, entry) in entries.iter().enumerate() {
        dep_indices.entry(entry.tool_id.clone()).or_insert(idx);
    }
    let jobs: Vec<pool::PoolJob<ProvisionEntry>> = entries
        .iter()
        .enumerate()
        .map(|(index, entry)| pool::PoolJob {
            index,
            same_step_deps: collect_same_step_dep_ids(
                &entry.tool_id,
                &entry.tool_requirement,
                crate::tools::dependency::known_dependency_type,
            )
            .iter()
            .filter_map(|dep_id| dep_indices.get(dep_id).copied())
            .collect(),
            input: entry.clone(),
        })
        .collect();

    // One pool for every tool: `TaskPool::for_tool_provisioning()` owns the
    // optional `MEDIAPM_TOOL_PROVISION_CONCURRENCY` cap, and an unset value
    // lets every entry start its resolve/fetch/process at once. A job awaits
    // only its same-step deps' published versions (before the composite/skip
    // check) and payload maps (before inlining), so nothing is serialized
    // behind an unrelated tool's full pipeline.
    let task_pool = TaskPool::for_tool_provisioning();
    // Pre-bind immutable views of the shared collaborators so the pool closure
    // captures plain `&` references (the mutable borrows are released once the
    // pool's closure/future are dropped, before the sequential apply below).
    let gen_view: &NickelDocument = &generated_doc;
    let live_view: &HashMap<String, Vec<ToolRegistryEntry>> = &live_state;
    let cas_view: &FileSystemCas = workspace_cas.as_ref();
    let cache_view: &ToolDownloadCache = &cache;
    let github_token_view: Option<&GitHubAuth<'_>> = github_auth.as_ref();
    let dep_view: &BTreeMap<String, usize> = &dep_indices;
    let progress_view: &OverallProgress = &progress;
    let deployments_view: &ToolDeployments = &deployments;
    let pool_provision = pool::run_pool(jobs, &task_pool, |job, gates, mut publisher| async move {
        let outcome = provision_entry(
            &job.input,
            gen_view,
            deployments_view,
            live_view,
            cas_view,
            cache_view,
            github_token_view,
            progress_group,
            recheck_override,
            self_binary_dir_override,
            &gates,
            &mut publisher,
            dep_view,
        )
        .await;
        // Count the entry the moment its provision future settles — inside
        // the concurrent phase, so the bar moves during the visible download
        // phase rather than only after the pool returns. A failure settles
        // too and counts; the entries the failure cancels never settle and
        // never count, so `position == total` still means every entry
        // terminated.
        progress_view.advance_once(job.index);
        outcome
    });

    // The pool is the phase's long part -- resolve, fetch, and process all run
    // inside it -- so the deadline wraps it here rather than the whole phase:
    // the cache opened above is always shut down below, even when the budget
    // expires mid-run. Dropping the pool future cancels every in-flight job at
    // its next await point (jobs run inline, never on spawned tasks).
    let pool_result = match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline.at.into(), pool_provision)
            .await
            .map_err(|_| tools_phase_timeout(deadline)),
        None => Ok(pool_provision.await),
    };

    // The pool is this phase's measured work. Once it has completed
    // successfully, everything below -- the cache shutdown, the apply loop,
    // the document and env writes, the prune sweep, the warnings capture -- is
    // finalization, so the overall bar sits full but cyan through it and only
    // `finish_bar_with_warnings` ends it. A failed or timed-out pool keeps the
    // active row and ends red.
    if matches!(&pool_result, Ok(Ok(_))) {
        pb.begin_finalizing();
    }

    // The pool was the cache's last use. Stop its background prune task and
    // wait for it — the task owns a `FileSystemCas` clone of the store, and
    // dropping the cache only requests an abort the runtime acts on at the
    // task's next scheduling point — then drop the cache, so every return
    // path below leaves the store fully released for the next open on this
    // path in this process.
    cache.shutdown().await;
    drop(cache);

    let pool_result = match pool_result {
        Ok(pool_result) => pool_result,
        Err(timeout) => {
            pb.finish_error();
            return Err(timeout);
        }
    };

    let mut resolved_keys: HashSet<String> = HashSet::new();
    match pool_result {
        Ok(outcomes) => {
            // A pool that finished just under the deadline can still leave the
            // phase past it once the cache is down. Stopping here keeps the
            // overrun to the shutdown and skips the document, env, and state
            // writes, exactly as expiring inside the pool does. A pool failure
            // is reported instead: it is a real error that the deadline may
            // only have closely followed.
            if let Some(deadline) = deadline
                && deadline.expired()
            {
                pb.finish_error();
                return Err(tools_phase_timeout(deadline));
            }
            // Apply outcomes sequentially in entry index order — equal to the
            // old dep-then-explicit order, because dedup keeps dep entries
            // first. The whole pool succeeded before anything is applied.
            for (idx, outcome) in outcomes {
                if let Some(resolved_key) = apply_entry_outcome(
                    &entries[idx],
                    outcome,
                    &mut generated_doc,
                    &deployments,
                    &mut report,
                    &mut live_state,
                    idx,
                    progress.as_ref(),
                ) {
                    resolved_keys.insert(resolved_key);
                }
            }
            // One structural pass clears stale siblings for every tool this run
            // provisioned, so every outcome path — fetched, no-payload, and both
            // skip shapes — is covered by the same code that writes the document.
            // The live key comes from the post-apply deployment state: a newly
            // fetched key is not the one the pre-sync records named.
            let provisioned_tool_ids: Vec<String> =
                report.tool_records.iter().map(|record| record.tool_id.clone()).collect();
            let post_apply_records: Vec<ToolRegistryEntry> =
                live_state.values().flat_map(|records| records.iter().cloned()).collect();
            let post_apply_deployments = ToolDeployments::from_records(&post_apply_records);
            clear_all_superseded_content_maps(
                &mut generated_doc,
                &post_apply_deployments,
                provisioned_tool_ids,
            );
        }
        Err(pool_failure) => {
            // Fail fast: the first provisioning failure aborts the whole sync.
            // run_pool already dropped every in-flight job (cancelling
            // downloads); this returns before any apply, document save, env
            // write, or state write, so a failed run leaves the workspace
            // unchanged. The overall bar is finished red to match.
            pb.finish_error();
            return Err(MediaPmError::Workflow(format!(
                "tool sync failed: {} ({}): {}",
                entries[pool_failure.index].tool_id,
                pool_failure.source.phase,
                pool_failure.source.source,
            )));
        }
    }

    // The generated document is a pure machine artifact. An entry survives only
    // when this sync resolved it (exact key) or when the conductor registers it as
    // a builtin. Nothing else can address a tool, so nothing else is kept.
    //
    // Superseded managed entries (older resolved keys for a tool this sync
    // provisioned) are retained because cached steps may still reference them by
    // their exact key (R38). They are resolved keys — namespaced managed keys or
    // legacy hashed keys produced by a previous sync — so they belong in
    // `resolved_keys`. A bare builtin-shaped key (no namespace, no hash) is not
    // a resolved key and must not survive.
    let builtin_names: HashSet<&str> =
        mediapm_conductor::tools::production_builtins().map(|builtin| builtin.name).collect();
    let builtin_ids: HashSet<&str> =
        mediapm_conductor::tools::production_builtins().map(|builtin| builtin.builtin_id).collect();
    let provisioned_tool_ids: HashSet<&str> =
        entries.iter().map(|entry| entry.tool_id.as_str()).collect();
    for key in generated_doc.tools.value().keys() {
        let logical_id = managed_tool_logical_id(key);
        if !provisioned_tool_ids.contains(logical_id) {
            continue;
        }
        let is_namespaced = key.starts_with(MEDIAPM_TOOL_NAMESPACE);
        let is_legacy_hashed = !is_namespaced && key.contains('@');
        if is_namespaced || is_legacy_hashed {
            resolved_keys.insert(key.clone());
        }
    }

    // One rule, read by the progress bar's count and by the `retain` below, so
    // the bar cannot promise a prune the document does not perform.
    let keeps_entry = |key: &str, spec: &mediapm_conductor::ToolSpec| {
        if matches!(spec.kind, mediapm_conductor::ToolKindSpec::Builtin { .. }) {
            return builtin_ids.contains(key);
        }
        resolved_keys.contains(key) || builtin_ids.contains(key) || builtin_names.contains(key)
    };

    // Refresh deployments after apply so live resolution/stamping/materialization
    // sees newly active keys, not pre-sync ones. Read before the prune bar
    // because the sweep's pre-check needs the active set, and the rewrite below
    // cannot change it: only provisioned tools are looked up, and a provisioned
    // tool's key is never a prune candidate.
    let deployments = {
        let records: Vec<ToolRegistryEntry> =
            live_state.values().flat_map(|records| records.iter().cloned()).collect();
        ToolDeployments::from_records(&records)
    };

    // The run's own record of what it provisioned, resolved through the
    // document. Derived rather than carried: a second map holding the same
    // runtimes is a second copy that can disagree with the document a step reads.
    let provisioned: Vec<String> =
        report.tool_records.iter().map(|record| record.tool_id.clone()).collect();
    let live_keys: Vec<String> =
        live_tool_specs(&generated_doc, &deployments, &provisioned).into_keys().collect();
    let active_conductor_ids: HashSet<String> = live_keys.iter().cloned().collect();

    // [prn] Bar: count the document entries the rewrite will drop. The
    // filesystem sweep that follows grows this total by the entries it
    // discovers, so the bar shows actual prune progress and its position never
    // exceeds its total.
    let prune_candidates = generated_doc
        .tools
        .value()
        .iter()
        .filter(|(key, spec)| !keeps_entry(key.as_str(), spec))
        .count();
    // The document rewrite is not the only prune work: the filesystem sweep
    // always runs, and it removes any top-level entry no active tool claims
    // even when the document named nothing to drop. Reading the sweep's own
    // rule here (one listing of the tools root, compared by the sanitized name
    // an entry is stored under) is what keeps that removal from happening
    // invisibly under the overall row's Finalizing state. A true no-op still
    // opens no row.
    let sweep_has_work = {
        let active_sanitized: HashSet<String> = active_conductor_ids
            .iter()
            .map(|id| mediapm_conductor::provision::sanitize_tool_id(id))
            .collect();
        std::fs::read_dir(&paths.tools_dir).is_ok_and(|entries| {
            entries.filter_map(Result::ok).any(|entry| {
                entry.file_type().is_ok_and(|kind| kind.is_dir())
                    && entry
                        .file_name()
                        .to_str()
                        .is_some_and(|name| !active_sanitized.contains(name))
            })
        })
    };
    // The prune bar belongs to the screen that is driving the sync. It is
    // registered after the provisioning loop, so the screen must still be live
    // here — the caller joins it only once this function returns. It starts at
    // the document candidate count (zero when only the sweep has work) and the
    // sweep grows it through `RetainEvent::Expected`.
    let prn_bar: Option<Arc<dyn ProgressBarApi>> = if prune_candidates > 0 || sweep_has_work {
        Some(progress_group.add_bar(prune_candidates as u64, "pruning [prn]"))
    } else {
        None
    };
    if let Some(ref bar) = prn_bar {
        // The prune pass is live work (Task 6); its finish parks the row.
        bar.set_animating(true);
    }

    let tools_before_rewrite = generated_doc.tools.value().len();
    generated_doc.tools.value_mut().retain(|key, spec| keeps_entry(key, spec));
    let actual_pruned = tools_before_rewrite - generated_doc.tools.value().len();
    pruned_tools += actual_pruned;
    if let Some(ref bar) = prn_bar {
        bar.advance(actual_pruned as u64);
    }

    debug_assert!(
        generated_doc.tools.value().iter().all(|(key, spec)| {
            !matches!(spec.kind, mediapm_conductor::ToolKindSpec::Builtin { .. })
                || mediapm_conductor::tools::production_builtins()
                    .any(|builtin| builtin.builtin_id == key)
        }),
        "a media tool was written with a builtin identity: {:?}",
        generated_doc
            .tools
            .value()
            .iter()
            .filter(|(key, spec)| {
                matches!(spec.kind, mediapm_conductor::ToolKindSpec::Builtin { .. })
                    && !mediapm_conductor::tools::production_builtins()
                        .any(|builtin| builtin.builtin_id == key.as_str())
            })
            .map(|(key, spec)| (key.clone(), spec.name.clone()))
            .collect::<Vec<_>>()
    );

    // Rebuild external_data from scratch: every hash a surviving tool content
    // map names, plus every hash a surviving workflow step references. A step
    // that names a bare CAS hash (the import builtin's payload) or an
    // `${external_data.<hash>}` expression is a consumer of those bytes, so
    // dropping its entry would both fail the conductor's encode invariant and
    // hand the payload to the GC. Hashes nothing references are excluded — no
    // separate cleanup needed.
    //
    // A step reference is declared without a description, because that is how
    // the plan declares the same hash when it synthesizes the step. A
    // description here would make the second sync rewrite the document the
    // first sync wrote, and an unchanged library has to leave it byte-identical.
    let mut data_usage = self::external_data::DataUsageTracker::new();
    for spec in generated_doc.tools.value().values() {
        for hash_str in spec.runtime.value().content_map.value().values() {
            if let Ok(hash) = hash_str.parse::<Hash>() {
                data_usage.record(hash, format!("managed tool content root for {}", spec.name));
            }
        }
    }
    let mut rebuilt = data_usage.finalize();
    for hash in self::external_data::referenced_hashes(&generated_doc) {
        rebuilt.entry(hash).or_insert(ExternalDataEntry {
            description: mediapm_utils::Value::Resolved::Default(None),
            save_mode: mediapm_utils::Value::Resolved::Explicit(OutputSaveMode::Saved),
        });
    }
    generated_doc.external_data = mediapm_utils::Value::Resolved::Explicit(rebuilt);

    // 4-6. Everything the tail of the pass writes: the tools runtime directory,
    // the materialized payloads, the generated env file and document, and the
    // removal of the tool directories no active tool claims.
    //
    // One fallible block, because the only thing its steps share is a single
    // error route, and the ending that route needs is chosen where the bar is:
    // a tail that fails ends the overall bar red, exactly as a resolve or fetch
    // failure above does, instead of leaving the caller's row animating while
    // an error unwinds past it. The bar is never finished inside the block.
    let tail_result: Result<mediapm_conductor::NickelDocument, MediaPmError> = async {
        // 4. Ensure the tools runtime directory exists.
        std::fs::create_dir_all(&paths.tools_dir).map_err(|source| MediaPmError::Io {
            operation: "creating tools directory".to_string(),
            path: paths.tools_dir.clone(),
            source,
        })?;

        // 4b. Record how a step stages each payload. The directory itself is
        // derived from the tools root and the tool id when a step runs, so the
        // document carries the decision only.
        stamp_payload_staging(
            &mut generated_doc,
            &deployments,
            &live_keys,
            &tool_staging_choices,
            *runtime.conductor.provisioned_tools.payload_staging_strategy.value(),
        );

        // 5. Write generated runtime env file from tool runtimes (keyed by
        //    conductor tool id — env names derive from the stripped mediapm id,
        //    path values from the sanitized conductor id).
        // One map, built here and dropped here: the env file needs a runtime per
        // live tool, and the document is where those runtimes live.
        let live = live_tool_specs(&generated_doc, &deployments, &provisioned);
        let runtimes: BTreeMap<String, ToolRuntime> = live
            .iter()
            .map(|(conductor_tool_id, spec)| {
                (
                    conductor_tool_id.clone(),
                    ToolRuntime {
                        content_map: mediapm_utils::Value::Resolved::Explicit(
                            spec.runtime.value().content_map.value().clone(),
                        ),
                        ..ToolRuntime::default()
                    },
                )
            })
            .collect();
        write_generated_dotenv(&paths.env_generated_file, &paths.tools_dir, &runtimes)?;

        // 5. Save generated document.
        //
        // The media workflows are reconciled after this returns and save again,
        // so a concurrent reader can observe this intermediate document: it
        // declares what the tools phase knows, and not yet what the media plan
        // adds. The external-data invariant can reject a merge of it against a
        // user document that names a hash only the media plan declares; the
        // reader's next attempt succeeds once the second save lands.
        //
        // The full conductor-owned runtime was stamped when the document was
        // loaded (see `stamp_conductor_runtime`), so this save and the media
        // workflow reconcile that follows both carry it. This is the first write
        // of a fresh workspace's generated document, and boot never creates one
        // (it only refreshes an existing file), so the stamp is what keeps the
        // first conductor run from seeing its own defaults.
        save_conductor_generated_document(paths, &mut generated_doc)?;

        // 6. Prune filesystem tool directories not in the active set. The
        //    provision cache keys directories by the sanitized conductor tool
        //    id (`tools_dir/<sanitize_tool_id(conductor_tool_id)>/payload/`),
        //    so the retain set must be conductor tool ids (the live set this
        //    run provisioned), never mediapm tool ids — a mediapm-id set would
        //    prune every provisioned directory.
        // A directory that survives its own removal is still on disk, and the
        // run that asked for it to go is the only place a reader can learn
        // that, so the failure joins the sync warnings instead of ending the
        // pass. The sweep continues past it either way.
        // The document rewrite is done; the filesystem sweep is the bar's last
        // work, so it enters finalization for it and only turns green when the
        // sweep returns.
        if let Some(ref bar) = prn_bar {
            bar.begin_finalizing();
        }
        // The sweep reports each directory's entry count before removing them,
        // so the bar's total only ever grows, and it reports each entry only
        // once it is gone. A skipped or locked directory reports neither, and a
        // failed removal reports no `Removed` for what stayed.
        let mut sweep_total = prune_candidates as u64;
        let sweep_bar = prn_bar.clone();
        let sweep_progress = move |event: RetainEvent| {
            let Some(ref bar) = sweep_bar else { return };
            match event {
                RetainEvent::Expected(entries) => {
                    sweep_total += entries;
                    bar.set_total(sweep_total);
                }
                RetainEvent::Removed => bar.advance(1),
            }
        };
        let sweep_warnings = retain_only_tool_dirs_with_progress(
            paths.tools_dir.clone(),
            active_conductor_ids,
            sweep_progress,
        )
        .await?;
        if let Some(ref bar) = prn_bar {
            finish_bar_with_warnings(bar.as_ref(), &sweep_warnings);
        }
        report.warnings.extend(sweep_warnings);

        Ok(generated_doc)
    }
    .await;

    let generated_doc = match tail_result {
        Ok(generated_doc) => generated_doc,
        Err(error) => {
            // The tail is where the pass writes, so a failure there leaves the
            // caller nothing it can execute from and the pass is over: both bars
            // the pass owns end red rather than animating under an error that the
            // caller propagates without finishing them. The prune bar is only
            // registered when the rewrite found candidates, so it is finished
            // here when it exists and skipped when it does not; that pass began
            // before the tail and nothing in the tail's failure ends it.
            if let Some(ref bar) = prn_bar {
                bar.finish_error();
            }
            pb.finish_error();
            return Err(error);
        }
    };

    report.pruned_tools = pruned_tools;
    record_github_auth(&mut report, github_auth.as_ref());

    // Finish the overall bar last, once every warning the pass can produce is
    // in: the prune sweep above appends its own warnings, so a run whose only
    // notice is a tool directory that survived removal must not end green.
    finish_bar_with_warnings(pb.as_ref(), &report.warnings);

    Ok(ToolSyncOutcome { report, generated_doc })
}

/// Records the staging choice on the generated document.
///
/// The payload directory is not recorded: it is derived from the tools root and
/// the conductor tool id when a step runs, so a document written here names no
/// host path and cannot disagree with the provisioner.
///
/// The staging strategy is the library's to choose, not the sync's: the document
/// records the library default once, each tool records the choice its
/// requirement stated, and a tool that stated none records `inherit` so the
/// default applies. Writing `in_place` here instead would override every
/// document that asks for another strategy, which is what made `hard_link`
/// unreachable from this crate.
fn stamp_payload_staging(
    generated_doc: &mut NickelDocument,
    deployments: &ToolDeployments,
    live_keys: &[String],
    tool_staging_choices: &BTreeMap<String, ConfigPayloadStaging>,
    library_payload_staging: PayloadStaging,
) {
    generated_doc.runtime.value_mut().conductor.provisioned_tools.payload_staging_strategy =
        mediapm_utils::Value::Resolved::Explicit(library_payload_staging);
    // T2: preserve the mutation when the top-level runtime wrapper was Default.
    if generated_doc.runtime.is_default() {
        generated_doc.runtime = generated_doc.runtime.clone().materialized();
    }
    for conductor_tool_id in live_keys {
        let Some(spec_key) = active_spec_key(generated_doc, deployments, conductor_tool_id) else {
            continue;
        };
        // `live_keys` holds conductor tool ids (`mediapm.tools.{name}@{hash}`,
        // or a legacy/bare id) while a requirement is keyed by the logical
        // mediapm tool id.
        let logical_id = managed_tool_logical_id(conductor_tool_id);
        let staging =
            tool_staging_choices.get(logical_id).copied().unwrap_or(ConfigPayloadStaging::Inherit);
        if let Some(spec) = generated_doc.tools.value_mut().get_mut(&spec_key) {
            if spec.runtime.value().content_map.value().is_empty() {
                continue;
            }
            spec.runtime.value_mut().payload_staging =
                mediapm_utils::Value::Resolved::Explicit(staging);
            // T2: preserve the mutation when the runtime wrapper was Default.
            if spec.runtime.is_default() {
                spec.runtime = spec.runtime.clone().materialized();
            }
        }
    }
}

/// Returns the generated-document key that holds a tool's active spec.
///
/// The live set carries conductor tool ids, but callers may still name a bare
/// tool id; `find_active_tool_spec` resolves either to the same spec the
/// materializer would use.
fn active_spec_key(
    generated_doc: &NickelDocument,
    deployments: &ToolDeployments,
    conductor_tool_id: &str,
) -> Option<String> {
    if generated_doc.tools.value().contains_key(conductor_tool_id) {
        return Some(conductor_tool_id.to_string());
    }
    let logical = managed_tool_logical_id(conductor_tool_id);
    find_active_tool_spec(generated_doc, deployments, logical).map(|(key, _spec)| key.clone())
}

#[cfg(test)]
mod tests_active_tool_spec;
#[cfg(test)]
mod tests_cache_root;
#[cfg(test)]
mod tests_composite_version;
#[cfg(test)]
mod tests_dep_change;
#[cfg(test)]
mod tests_dependency_specs;
#[cfg(test)]
mod tests_fetch_warnings;
#[cfg(test)]
mod tests_generated_document;
#[cfg(test)]
mod tests_github_auth;
#[cfg(test)]
mod tests_managed_tools_registry;
#[cfg(test)]
mod tests_multi_tool_sync;
#[cfg(test)]
mod tests_overall_bar;
#[cfg(test)]
mod tests_payload_roots;
#[cfg(test)]
mod tests_provision_concurrency;
#[cfg(test)]
mod tests_provisioning_entries;
#[cfg(test)]
mod tests_prune_bar;
#[cfg(test)]
mod tests_pruning;
#[cfg(test)]
mod tests_same_step_deps;
#[cfg(test)]
mod tests_skip_path;
#[cfg(test)]
mod tests_tool_change_counts;
#[cfg(test)]
mod tests_tool_pinning;
#[cfg(test)]
mod tests_tool_sync_cache;

/// A hermetic self-binary fixture root owned by one caller's scope.
///
/// Holds the three release-named stand-ins `resolve_self_binary_platforms`
/// looks for under `libexec/mediapm/`, the installed layout. The root is a fresh `mediapm-output-*` directory, unique per
/// call: two nextest processes can never share a path and read each other's
/// half-written fixture. Every file is created with `create_new`, which refuses
/// an existing path (including a symlink) rather than following it. Dropping the
/// fixture removes the root, so a caller never keeps just the path.
#[cfg(test)]
struct SelfBinaryTestFixture {
    /// The root holding the platform stand-ins.
    root: mediapm_utils::temp::ManagedTempDir,
}

#[cfg(test)]
impl SelfBinaryTestFixture {
    /// Writes the three release-named stand-ins under a fresh root.
    fn create() -> Self {
        use std::io::Write;
        let root = mediapm_utils::temp::output_dir().expect("create self-binary fixture dir");
        let payload_dir = root.path().join("libexec").join("mediapm");
        std::fs::create_dir_all(&payload_dir).expect("create self-binary payload dir");
        for platform in PLATFORMS {
            let path = payload_dir.join(platform.release_name());
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .expect("create self-binary fixture");
            file.write_all(format!("{}-self-binary", platform.os).as_bytes())
                .expect("write self-binary fixture");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mut perms = std::fs::symlink_metadata(&path).expect("meta").permissions();
                perms.set_mode(0o755);
                std::fs::set_permissions(&path, perms).expect("chmod");
            }
        }
        Self { root }
    }

    /// The fixture root, standing in for the executable's directory.
    fn dir(&self) -> &Path {
        self.root.path()
    }
}

#[cfg(test)]
mod tests_self_binary;

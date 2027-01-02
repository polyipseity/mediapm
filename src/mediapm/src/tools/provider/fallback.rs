//! Fallback chain builder and external-stage resolver for mediapm builtin tools.
//!
//! Mediapm self-binary tools (`media-tagger`, `media-tag-edit`) are provisioned
//! as normal CAS payloads through a generic conductor [`SourceProducer::Chain`].
//! This module owns the chain shape (local sibling, exact-version release URL,
//! debug-only GitHub Actions artifact, optional runtime generation) and the
//! [`PayloadStageResolver`] that resolves the external stages.

use std::path::PathBuf;
use std::sync::Arc;

use mediapm_conductor::cache_user_level::UserLevelCache;
use mediapm_conductor::tools::provider::{
    ArchiveLayout, ExecutableName, ExternalPayloadResult, ExternalPayloadStage,
    PayloadCandidate, PayloadStageResolver, ResolvedSource, ResolvedToolFetch, SourceProducer,
};
use mediapm_platforms::Platform;

use super::GitHubAuth;

/// Runtime generator for a managed tool payload.
///
/// Returns the raw payload bytes for `(tool_id, os, arch)` on success. A
/// runtime that does not install a generator leaves the corresponding chain
/// candidate absent, so the generator is never called when it is not present.
#[derive(Clone)]
pub struct ToolPayloadGenerator(
    Arc<dyn Fn(&str, &str, &str) -> Result<Vec<u8>, String> + Send + Sync>,
);

impl ToolPayloadGenerator {
    /// Wraps a generator closure.
    #[must_use]
    pub fn new(
        f: impl Fn(&str, &str, &str) -> Result<Vec<u8>, String> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(f))
    }

    /// Generates payload bytes for one tool/platform target.
    ///
    /// # Errors
    ///
    /// Returns the generator's error message.
    pub fn generate(&self, tool_id: &str, os: &str, arch: &str) -> Result<Vec<u8>, String> {
        (self.0)(tool_id, os, arch)
    }
}

impl std::fmt::Debug for ToolPayloadGenerator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ToolPayloadGenerator(..)")
    }
}

/// Returns the resolved source descriptors for a mediapm self-binary builtin.
///
/// Each supported platform becomes one source whose producer is a
/// [`SourceProducer::Chain`] tried in fallback order: installed sibling,
/// exact-version GitHub release, debug-only GitHub Actions artifact, then an
/// optional runtime generator.
#[must_use]
pub(crate) fn mediapm_builtin_sources(
    tool_id: &str,
    generator_installed: bool,
) -> ResolvedToolFetch {
    let sources = mediapm_platforms::PLATFORMS
        .into_iter()
        .map(|platform| ResolvedSource {
            os: platform.os.to_string(),
            arch: platform.arch.to_string(),
            producer: SourceProducer::Chain {
                candidates: build_candidates(tool_id, platform, generator_installed),
            },
            expected_size: None,
            size_hint_bytes: None,
            identity: None,
            layout: ArchiveLayout { strip_components: 0, executable: ExecutableName::Canonical },
        })
        .collect();
    ResolvedToolFetch { tool_id: tool_id.to_string(), sources }
}

/// Builds the fallback candidates for one platform slot in the order the brief
/// specifies.
fn build_candidates(
    tool_id: &str,
    platform: Platform,
    generator_installed: bool,
) -> Vec<PayloadCandidate> {
    let mut candidates = Vec::new();

    if let Some(path) = installed_sibling_candidate(platform) {
        candidates.push(PayloadCandidate::LocalFile { path });
    }
    // Debug-only: also try the cargo target debug candidate when it exists.
    // Never a release target dir, and never a test env override in release.
    if cfg!(debug_assertions) {
        if let Some(path) = debug_target_candidate(platform) {
            let dominated = candidates
                .iter()
                .any(|c| matches!(c, PayloadCandidate::LocalFile { path: p } if p == &path));
            if !dominated {
                candidates.push(PayloadCandidate::LocalFile { path });
            }
        }
    }

    // Exact release URL for this build's version.
    let release_url = format!(
        "{}/polyipseity/mediapm/releases/download/v{}/{}",
        super::github_download_base(),
        env!("CARGO_PKG_VERSION"),
        platform.release_name()
    );
    candidates.push(PayloadCandidate::Fetch { urls: vec![release_url] });

    // Debug-only GitHub Actions artifact.
    if cfg!(debug_assertions) {
        candidates.push(PayloadCandidate::External {
            stage: ExternalPayloadStage::GithubActionsArtifact {
                owner: "polyipseity".to_string(),
                repo: "mediapm".to_string(),
                workflow: "release-rolling.yml".to_string(),
                artifact: "mediapm-platforms".to_string(),
                member: platform.release_name(),
            },
        });
    }

    // Optional runtime generation.
    if generator_installed {
        candidates.push(PayloadCandidate::External {
            stage: ExternalPayloadStage::Generated {
                tool_id: tool_id.to_string(),
                os: platform.os.to_string(),
                arch: platform.arch.to_string(),
            },
        });
    }

    candidates
}

/// LocalFile sibling next to the executing binary: `<exe_dir>/libexec/mediapm/<release_name()>`.
fn installed_sibling_candidate(platform: Platform) -> Option<PathBuf> {
    let exe = std::env::current_exe().ok()?;
    let dir = exe.parent()?;
    Some(dir.join("libexec").join("mediapm").join(platform.release_name()))
}

/// Debug-only cargo target candidate:
/// `<CARGO_TARGET_DIR or ./target>/<target_triple>/debug/mediapm[.exe]` when it exists.
fn debug_target_candidate(platform: Platform) -> Option<PathBuf> {
    let target_root = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("target"));
    let candidate = target_root
        .join(platform.target_triple)
        .join("debug")
        .join(format!("mediapm{}", platform.exe_suffix));
    if candidate.is_file() { Some(candidate) } else { None }
}

/// Resolves external payload stages for mediapm builtin chains.
pub(crate) struct ToolPayloadResolver<'a> {
    /// GitHub auth for Actions artifact downloads (optional).
    pub(crate) github_token: Option<&'a GitHubAuth<'a>>,
    /// Optional runtime generator.
    pub(crate) generator: Option<&'a ToolPayloadGenerator>,
    /// Cache used for artifact bytes.
    pub(crate) cache: Option<&'a UserLevelCache>,
    /// Cache domain for artifact bytes.
    pub(crate) cache_domain: &'a str,
}

impl ToolPayloadResolver<'_> {
    async fn resolve_github_actions_artifact(
        &self,
        owner: &str,
        repo: &str,
        workflow: &str,
        artifact: &str,
        member: &str,
    ) -> Result<Option<ExternalPayloadResult>, String> {
        if !cfg!(debug_assertions) {
            return Ok(None);
        }
        let client = mediapm_conductor::http::client::shared_http_client()
            .map_err(|e| format!("HTTP client unavailable: {e}"))?;
        let runs_url = format!(
            "{}/repos/{owner}/{repo}/actions/workflows/{workflow}/runs?status=success&per_page=20",
            super::github_api_base()
        );
        let runs_bytes = super::github_api_get(&client, &runs_url, self.github_token)
            .await
            .map_err(|e| e.to_string())?;
        let runs: serde_json::Value =
            serde_json::from_slice(&runs_bytes).map_err(|e| format!("parse runs: {e}"))?;
        let Some(items) = runs.get("workflow_runs").and_then(|v| v.as_array()) else {
            return Ok(None);
        };
        for run in items {
            let Some(run_id) = run.get("id").and_then(|v| v.as_u64()) else {
                continue;
            };
            let artifacts_url = format!(
                "{}/repos/{owner}/{repo}/actions/runs/{run_id}/artifacts?per_page=100",
                super::github_api_base()
            );
            let artifacts_bytes =
                match super::github_api_get(&client, &artifacts_url, self.github_token).await {
                    Ok(v) => v,
                    Err(_) => continue,
                };
            let artifacts: serde_json::Value = match serde_json::from_slice(&artifacts_bytes) {
                Ok(v) => v,
                Err(_) => continue,
            };
            let Some(arts) = artifacts.get("artifacts").and_then(|v| v.as_array()) else {
                continue;
            };
            for art in arts {
                let name = art.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let expired = art.get("expired").and_then(|v| v.as_bool()).unwrap_or(false);
                if name != artifact || expired {
                    continue;
                }
                let Some(artifact_id) = art.get("id").and_then(|v| v.as_u64()) else {
                    continue;
                };
                let updated_at = art.get("updated_at").and_then(|v| v.as_str()).unwrap_or("");
                let cache_key = format!(
                    "https://api.github.com/repos/{owner}/{repo}/actions/artifacts/{artifact_id}/zip#{member}@{updated_at}"
                );
                if let Some(cache) = self.cache {
                    if let Some(bytes) = cache.lookup_bytes(self.cache_domain, &cache_key).await {
                        if let Some(member_bytes) = extract_zip_member(&bytes, member)? {
                            return Ok(Some(ExternalPayloadResult {
                                bytes: member_bytes,
                                actual_url: Some(cache_key),
                                cached: true,
                            }));
                        }
                    }
                }
                let download_url = format!(
                    "{}/repos/{owner}/{repo}/actions/artifacts/{artifact_id}/zip",
                    super::github_api_base()
                );
                let zip_bytes = super::github_api_get(&client, &download_url, self.github_token)
                    .await
                    .map_err(|e| e.to_string())?;
                if let Some(cache) = self.cache {
                    cache.store_bytes(self.cache_domain, &cache_key, &zip_bytes).await;
                }
                if let Some(member_bytes) = extract_zip_member(&zip_bytes, member)? {
                    return Ok(Some(ExternalPayloadResult {
                        bytes: member_bytes,
                        actual_url: Some(cache_key),
                        cached: false,
                    }));
                }
            }
        }
        Ok(None)
    }
}

impl PayloadStageResolver for ToolPayloadResolver<'_> {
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
        Box::pin(async move {
            match stage {
                ExternalPayloadStage::Generated { tool_id, os, arch } => {
                    let Some(generator) = self.generator else {
                        return Ok(None);
                    };
                    let bytes = generator.generate(tool_id, os, arch)?;
                    Ok(Some(ExternalPayloadResult { bytes, actual_url: None, cached: false }))
                }
                ExternalPayloadStage::GithubActionsArtifact {
                    owner,
                    repo,
                    workflow,
                    artifact,
                    member,
                } => {
                    self.resolve_github_actions_artifact(
                        owner, repo, workflow, artifact, member,
                    )
                    .await
                }
            }
        })
    }
}

/// Extracts one exact member from a zip archive.
fn extract_zip_member(zip_bytes: &[u8], member: &str) -> Result<Option<Vec<u8>>, String> {
    let reader = std::io::Cursor::new(zip_bytes);
    let mut archive = zip::ZipArchive::new(reader).map_err(|e| format!("open artifact zip: {e}"))?;
    for i in 0..archive.len() {
        let mut file = archive.by_index(i).map_err(|e| format!("read artifact zip entry: {e}"))?;
        if file.is_dir() {
            continue;
        }
        let name = file
            .name()
            .map_err(|e| format!("read artifact zip entry name: {e}"))?
            .into_owned();
        let basename = name.rsplit('/').next().unwrap_or(&name);
        if name == member || basename == member {
            let mut buf = Vec::new();
            std::io::Read::read_to_end(&mut file, &mut buf)
                .map_err(|e| format!("read artifact member {member}: {e}"))?;
            return Ok(Some(buf));
        }
    }
    Ok(None)
}

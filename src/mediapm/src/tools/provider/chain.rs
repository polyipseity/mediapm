//! Source chain builder and external-stage resolver for mediapm builtin tools.
//!
//! Mediapm builtins (`media-tagger`, `media-tag-edit`) are provisioned as normal
//! CAS payloads through a generic conductor [`SourceProducer::Chain`]. This
//! module owns the chain shape (local sibling, exact-version release URL,
//! debug-only GitHub Actions artifact, optional runtime generation) and the
//! [`PayloadStageResolver`] that resolves the external stages.

use std::path::PathBuf;
use std::sync::Arc;

use mediapm_conductor::cache_user_level::UserLevelCache;
use mediapm_conductor::tools::provider::{
    ArchiveLayout, ExecutableName, ExternalPayloadResult, ExternalPayloadStage, PayloadCandidate,
    PayloadStageResolver, ResolvedSource, ResolvedToolFetch, SourceProducer,
};
use mediapm_platforms::Platform;

use super::GitHubAuth;

/// Build profile controlling debug-only source candidates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PayloadBuildProfile {
    /// Debug build: allows debug-only candidates (cargo target, Actions artifact).
    Debug,
    /// Release build: omits debug-only candidates.
    Release,
}

impl PayloadBuildProfile {
    /// Returns the profile for the current build.
    #[must_use]
    pub(crate) fn current() -> Self {
        if cfg!(debug_assertions) { Self::Debug } else { Self::Release }
    }
}

type PayloadGeneratorFn = dyn Fn(&str, &str, &str) -> Result<Vec<u8>, String> + Send + Sync;

/// Runtime generator for a managed tool payload.
///
/// Returns the raw payload bytes for `(tool_id, os, arch)` on success. A
/// runtime that does not install a generator leaves the corresponding chain
/// candidate absent, so the generator is never called when it is not present.
#[derive(Clone)]
pub struct ToolPayloadGenerator(Arc<PayloadGeneratorFn>);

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

/// Returns the resolved source descriptors for a mediapm builtin.
///
/// Each supported platform becomes one source whose producer is a
/// [`SourceProducer::Chain`] tried in source-chain order: installed sibling,
/// debug-only existing cargo target candidate, exact-version GitHub release,
/// debug-only GitHub Actions artifact, then an optional runtime generator.
#[must_use]
pub(crate) fn mediapm_builtin_fetch(
    tool_id: &str,
    current_exe: &std::path::Path,
    profile: PayloadBuildProfile,
    stubs_enabled: bool,
) -> ResolvedToolFetch {
    let sources = mediapm_platforms::PLATFORMS
        .into_iter()
        .map(|platform| ResolvedSource {
            os: platform.os.to_string(),
            arch: platform.arch.to_string(),
            producer: SourceProducer::Chain {
                candidates: build_candidates(
                    tool_id,
                    current_exe,
                    profile,
                    platform,
                    stubs_enabled,
                ),
            },
            expected_size: None,
            size_hint_bytes: None,
            identity: None,
            layout: ArchiveLayout { strip_components: 0, executable: ExecutableName::Canonical },
        })
        .collect();
    ResolvedToolFetch { tool_id: tool_id.to_string(), sources }
}

/// Builds the source candidates for one platform slot in source-chain order.
fn build_candidates(
    tool_id: &str,
    current_exe: &std::path::Path,
    profile: PayloadBuildProfile,
    platform: Platform,
    stubs_enabled: bool,
) -> Vec<PayloadCandidate> {
    let mut candidates = Vec::new();
    let mut push_local = |path: PathBuf| {
        if !candidates
            .iter()
            .any(|c| matches!(c, PayloadCandidate::LocalFile { path: p } if p == &path))
        {
            candidates.push(PayloadCandidate::LocalFile { path });
        }
    };

    if let Some(path) = installed_sibling_candidate(current_exe, platform) {
        push_local(path);
    }
    if profile == PayloadBuildProfile::Debug {
        for path in debug_target_candidates(current_exe, platform) {
            if path.is_file() {
                push_local(path);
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
    if profile == PayloadBuildProfile::Debug {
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

    // Development-only runtime generation.
    if profile == PayloadBuildProfile::Debug && stubs_enabled {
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

/// `LocalFile` sibling next to the executing binary: `<exe_dir>/libexec/mediapm/<release_name()>`.
fn installed_sibling_candidate(
    current_exe: &std::path::Path,
    platform: Platform,
) -> Option<PathBuf> {
    let dir = current_exe.parent()?;
    Some(dir.join("libexec").join("mediapm").join(platform.release_name()))
}

/// Debug cargo target candidates for a builtin platform payload.
///
/// For the host platform this checks the plain `target/debug/mediapm[.exe]`
/// layout produced by normal `cargo build`/`cargo run` as well as the
/// triple-scoped layout. For non-host platforms it checks only the
/// triple-scoped layout.
fn debug_target_candidates(current_exe: &std::path::Path, platform: Platform) -> Vec<PathBuf> {
    debug_target_candidates_for_roots(platform, &target_roots(current_exe))
}

fn target_roots(current_exe: &std::path::Path) -> Vec<PathBuf> {
    let mut roots = Vec::new();
    if let Some(dir) = std::env::var_os("CARGO_TARGET_DIR") {
        push_unique_path(&mut roots, PathBuf::from(dir));
    }
    if let Some(root) = target_root_from_exe(current_exe) {
        push_unique_path(&mut roots, root);
    }
    push_unique_path(&mut roots, PathBuf::from("target"));
    roots
}

fn push_unique_path(paths: &mut Vec<PathBuf>, path: PathBuf) {
    if !paths.iter().any(|existing| existing == &path) {
        paths.push(path);
    }
}

fn target_root_from_exe(current_exe: &std::path::Path) -> Option<PathBuf> {
    for ancestor in current_exe.ancestors() {
        let name = ancestor.file_name()?.to_string_lossy();
        if name != "debug" && name != "release" {
            continue;
        }
        let parent = ancestor.parent()?;
        let parent_name = parent.file_name().map(|n| n.to_string_lossy());
        if parent_name.as_deref().is_some_and(|n| n.contains('-')) {
            return parent.parent().map(PathBuf::from);
        }
        return Some(parent.to_path_buf());
    }
    None
}

fn debug_target_candidates_for_roots(platform: Platform, roots: &[PathBuf]) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let is_host = platform.os == std::env::consts::OS && platform.arch == std::env::consts::ARCH;
    let exe_name = format!("mediapm{}", platform.exe_suffix);
    for root in roots {
        if is_host {
            push_unique_path(&mut out, root.join("debug").join(&exe_name));
        }
        push_unique_path(&mut out, root.join(platform.target_triple).join("debug").join(&exe_name));
    }
    out
}

#[derive(serde::Deserialize)]
struct WorkflowRunsResponse {
    workflow_runs: Vec<WorkflowRun>,
}

#[derive(serde::Deserialize)]
struct WorkflowRun {
    id: u64,
}

#[derive(serde::Deserialize)]
struct RunArtifactsResponse {
    artifacts: Vec<RunArtifact>,
}

#[derive(serde::Deserialize)]
struct RunArtifact {
    id: u64,
    name: String,
    expired: bool,
    updated_at: String,
}

/// Resolves external payload stages for mediapm builtin chains.
pub(crate) struct ToolPayloadResolver<'a> {
    /// Build profile controlling dev-only source stages.
    pub(crate) profile: PayloadBuildProfile,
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
    #[expect(
        clippy::too_many_lines,
        reason = "artifact metadata/download/cache flow stays linear until Task 4 consolidates it"
    )]
    async fn resolve_github_actions_artifact(
        &self,
        owner: &str,
        repo: &str,
        workflow: &str,
        artifact: &str,
        member: &str,
    ) -> Result<Option<ExternalPayloadResult>, String> {
        if self.profile != PayloadBuildProfile::Debug {
            return Ok(None);
        }
        let client = mediapm_conductor::http::client::shared_http_client()
            .map_err(|e| format!("HTTP client unavailable: {e}"))?;
        let runs_url = format!(
            "{}/repos/{owner}/{repo}/actions/workflows/{workflow}/runs?status=success&per_page=20",
            super::github_api_base()
        );
        let runs_bytes =
            super::github_api_get(client, &runs_url, self.github_token).await.map_err(|e| {
                format!(
                    "GitHub Actions runs request failed for {owner}/{repo} workflow {workflow}: {e}"
                )
            })?;
        let runs: WorkflowRunsResponse = serde_json::from_slice(&runs_bytes).map_err(|e| {
            format!("GitHub Actions runs parse failed for {owner}/{repo} workflow {workflow}: {e}")
        })?;
        if runs.workflow_runs.is_empty() {
            return Ok(None);
        }

        let mut last_expired_match: Option<(u64, u64)> = None;
        for run in &runs.workflow_runs {
            let run_id = run.id;
            let artifacts_url = format!(
                "{}/repos/{owner}/{repo}/actions/runs/{run_id}/artifacts?per_page=100",
                super::github_api_base()
            );
            let artifacts_bytes =
                super::github_api_get(client, &artifacts_url, self.github_token)
                    .await
                    .map_err(|e| {
                        format!(
                            "GitHub Actions artifacts request failed for {owner}/{repo} run {run_id}: {e}"
                        )
                    })?;
            let artifacts: RunArtifactsResponse = serde_json::from_slice(&artifacts_bytes)
                .map_err(|e| {
                    format!(
                        "GitHub Actions artifacts parse failed for {owner}/{repo} run {run_id}: {e}"
                    )
                })?;

            let mut matched_name = false;
            for art in &artifacts.artifacts {
                if art.name != artifact {
                    continue;
                }
                matched_name = true;
                if art.expired {
                    last_expired_match = Some((art.id, run_id));
                    continue;
                }
                let artifact_id = art.id;
                let updated_at = &art.updated_at;
                let cache_key = format!(
                    "https://api.github.com/repos/{owner}/{repo}/actions/artifacts/{artifact_id}/zip#{member}@{updated_at}"
                );
                if let Some(cache) = self.cache
                    && let Some(bytes) = cache.lookup_bytes(self.cache_domain, &cache_key).await
                {
                    let member_bytes = extract_zip_member(&bytes, member)?.ok_or_else(|| {
                        format!(
                            "GitHub Actions artifact {artifact} (id {artifact_id}, run {run_id}) missing member {member}"
                        )
                    })?;
                    cache.touch(self.cache_domain, &cache_key);
                    return Ok(Some(ExternalPayloadResult {
                        bytes: member_bytes,
                        actual_url: Some(cache_key),
                        cached: true,
                    }));
                }
                let download_url = format!(
                    "{}/repos/{owner}/{repo}/actions/artifacts/{artifact_id}/zip",
                    super::github_api_base()
                );
                let zip_bytes =
                    super::github_api_get(client, &download_url, self.github_token)
                        .await
                        .map_err(|e| {
                            let msg = e.to_string();
                            if msg.contains("HTTP 410") {
                                format!(
                                    "GitHub Actions artifact {artifact} (id {artifact_id}, run {run_id}) download failed: artifact expired (HTTP 410): {msg}"
                                )
                            } else {
                                format!(
                                    "GitHub Actions artifact {artifact} (id {artifact_id}, run {run_id}) download failed: {msg}"
                                )
                            }
                        })?;
                if let Some(cache) = self.cache {
                    cache.store_bytes(self.cache_domain, &cache_key, &zip_bytes).await;
                }
                let member_bytes = extract_zip_member(&zip_bytes, member)?.ok_or_else(|| {
                    format!(
                        "GitHub Actions artifact {artifact} (id {artifact_id}, run {run_id}) missing member {member}"
                    )
                })?;
                return Ok(Some(ExternalPayloadResult {
                    bytes: member_bytes,
                    actual_url: Some(cache_key),
                    cached: false,
                }));
            }
            if !matched_name {
                // No artifact with this name in this run; keep scanning older runs.
            }
        }

        if let Some((expired_artifact_id, expired_run_id)) = last_expired_match {
            return Err(format!(
                "GitHub Actions artifact {artifact} (id {expired_artifact_id}, run {expired_run_id}) for {owner}/{repo} workflow {workflow} is expired (HTTP 410) and no usable non-expired artifact was found"
            ));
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
                    if self.profile != PayloadBuildProfile::Debug {
                        return Ok(None);
                    }
                    let Some(generator) = self.generator else {
                        return Ok(None);
                    };
                    let bytes = generator.generate(tool_id, os, arch)?;
                    Ok(Some(ExternalPayloadResult {
                        bytes,
                        actual_url: Some(format!("generated://{tool_id}/{os}/{arch}")),
                        cached: false,
                    }))
                }
                ExternalPayloadStage::GithubActionsArtifact {
                    owner,
                    repo,
                    workflow,
                    artifact,
                    member,
                } => {
                    self.resolve_github_actions_artifact(owner, repo, workflow, artifact, member)
                        .await
                }
            }
        })
    }
}

/// Extracts one exact member from a zip archive.
fn extract_zip_member(zip_bytes: &[u8], member: &str) -> Result<Option<Vec<u8>>, String> {
    let reader = std::io::Cursor::new(zip_bytes);
    let mut archive =
        zip::ZipArchive::new(reader).map_err(|e| format!("open artifact zip: {e}"))?;
    for i in 0..archive.len() {
        let mut file = archive.by_index(i).map_err(|e| format!("read artifact zip entry: {e}"))?;
        if file.is_dir() {
            continue;
        }
        let name =
            file.name().map_err(|e| format!("read artifact zip entry name: {e}"))?.into_owned();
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::example_isolation::lock_process_env;
    use mediapm_conductor::cache_user_level::UserLevelCache;
    use mediapm_conductor::tools::provider::PayloadStageResolver;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn make_zip(member_name: &str, contents: &[u8]) -> Vec<u8> {
        let mut cursor = std::io::Cursor::new(Vec::new());
        {
            let mut writer = zip::ZipWriter::new(&mut cursor);
            let options = zip::write::SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Stored);
            writer.start_file(member_name, options).unwrap();
            std::io::Write::write_all(&mut writer, contents).unwrap();
            writer.finish().unwrap();
        }
        cursor.into_inner()
    }

    fn artifact_stage(member: &str) -> ExternalPayloadStage {
        ExternalPayloadStage::GithubActionsArtifact {
            owner: "polyipseity".to_string(),
            repo: "mediapm".to_string(),
            workflow: "release-rolling.yml".to_string(),
            artifact: "mediapm-platforms".to_string(),
            member: member.to_string(),
        }
    }

    async fn open_cache() -> (UserLevelCache, mediapm_utils::temp::ManagedTempDir) {
        let temp_dir = mediapm_utils::temp::cache_dir().unwrap();
        let cache =
            UserLevelCache::open(temp_dir.path(), "test_metadata.json", 3600).await.unwrap();
        (cache, temp_dir)
    }

    fn set_api_base(
        server: &MockServer,
    ) -> (parking_lot::ReentrantMutexGuard<'static, ()>, Option<std::ffi::OsString>) {
        let guard = lock_process_env();
        let prev = std::env::var_os(super::super::GITHUB_API_BASE_ENV);
        // SAFETY: process env lock is held for the duration of the test.
        unsafe {
            std::env::set_var(super::super::GITHUB_API_BASE_ENV, server.uri());
        }
        (guard, prev)
    }

    fn restore_api_base(prev: Option<std::ffi::OsString>) {
        // SAFETY: process env lock is held by caller.
        unsafe {
            match prev {
                Some(v) => std::env::set_var(super::super::GITHUB_API_BASE_ENV, v),
                None => std::env::remove_var(super::super::GITHUB_API_BASE_ENV),
            }
        }
    }

    #[tokio::test]
    async fn resolver_artifact_picks_newest_successful_nonexpired_run() {
        let server = MockServer::start().await;
        let member = "mediapm-x86_64-unknown-linux-musl";
        let zip_bytes = make_zip(member, b"payload-newest");
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/workflows/release-rolling.yml/runs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "workflow_runs": [
                    { "id": 200 },
                    { "id": 100 }
                ]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/runs/200/artifacts"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "artifacts": [
                    { "id": 20, "name": "mediapm-platforms", "expired": false, "updated_at": "2027-01-02T00:00:00Z" }
                ]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/artifacts/20/zip"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(zip_bytes))
            .mount(&server)
            .await;

        let (_guard, prev) = set_api_base(&server);
        let resolver = ToolPayloadResolver {
            profile: PayloadBuildProfile::Debug,
            github_token: None,
            generator: None,
            cache: None,
            cache_domain: "default",
        };
        let result = resolver.resolve(&artifact_stage(member)).await;
        restore_api_base(prev);

        let result = result.expect("resolve should succeed").expect("artifact should be found");
        assert_eq!(result.bytes, b"payload-newest");
        assert!(!result.cached);
        assert!(result.actual_url.as_deref().unwrap_or("").contains("/actions/artifacts/20/zip"));
        assert!(
            result
                .actual_url
                .as_deref()
                .unwrap_or("")
                .contains("#mediapm-x86_64-unknown-linux-musl@2027-01-02T00:00:00Z")
        );
    }

    #[tokio::test]
    async fn resolver_artifact_skips_expired_and_older_runs() {
        let server = MockServer::start().await;
        let member = "mediapm-x86_64-unknown-linux-musl";
        let zip_old = make_zip(member, b"payload-old");
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/workflows/release-rolling.yml/runs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "workflow_runs": [
                    { "id": 300 },
                    { "id": 200 },
                    { "id": 100 }
                ]
            })))
            .mount(&server)
            .await;
        // Newest run has expired matching artifact.
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/runs/300/artifacts"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "artifacts": [
                    { "id": 30, "name": "mediapm-platforms", "expired": true, "updated_at": "2027-01-03T00:00:00Z" }
                ]
            })))
            .mount(&server)
            .await;
        // Middle run has non-matching artifact.
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/runs/200/artifacts"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "artifacts": [
                    { "id": 21, "name": "other-artifact", "expired": false, "updated_at": "2027-01-02T00:00:00Z" }
                ]
            })))
            .mount(&server)
            .await;
        // Older run has valid matching artifact.
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/runs/100/artifacts"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "artifacts": [
                    { "id": 10, "name": "mediapm-platforms", "expired": false, "updated_at": "2027-01-01T00:00:00Z" }
                ]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/artifacts/10/zip"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(zip_old))
            .mount(&server)
            .await;

        let (_guard, prev) = set_api_base(&server);
        let resolver = ToolPayloadResolver {
            profile: PayloadBuildProfile::Debug,
            github_token: None,
            generator: None,
            cache: None,
            cache_domain: "default",
        };
        let result = resolver.resolve(&artifact_stage(member)).await;
        restore_api_base(prev);

        let result = result.expect("resolve should succeed").expect("artifact should be found");
        assert_eq!(result.bytes, b"payload-old");
        assert!(result.actual_url.as_deref().unwrap_or("").contains("/actions/artifacts/10/zip"));
    }

    #[tokio::test]
    async fn resolver_artifact_missing_member_errors() {
        let server = MockServer::start().await;
        let zip_bytes = make_zip("some-other-member", b"wrong");
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/workflows/release-rolling.yml/runs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "workflow_runs": [{ "id": 100 }]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/runs/100/artifacts"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "artifacts": [
                    { "id": 10, "name": "mediapm-platforms", "expired": false, "updated_at": "2027-01-01T00:00:00Z" }
                ]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/artifacts/10/zip"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(zip_bytes))
            .mount(&server)
            .await;

        let (_guard, prev) = set_api_base(&server);
        let resolver = ToolPayloadResolver {
            profile: PayloadBuildProfile::Debug,
            github_token: None,
            generator: None,
            cache: None,
            cache_domain: "default",
        };
        let err = resolver
            .resolve(&artifact_stage("mediapm-x86_64-unknown-linux-musl"))
            .await
            .expect_err("missing member should error");
        restore_api_base(prev);

        assert!(err.contains("missing member"), "error should name missing member: {err}");
        assert!(
            err.contains("mediapm-x86_64-unknown-linux-musl"),
            "error should name member: {err}"
        );
        assert!(
            err.contains("10") || err.contains("run 100"),
            "error should name artifact/run: {err}"
        );
    }

    #[tokio::test]
    async fn resolver_artifact_cache_hit_touches_and_reports_cached() {
        let server = MockServer::start().await;
        let member = "mediapm-x86_64-unknown-linux-musl";
        let zip_bytes = make_zip(member, b"cached-payload");
        // Only metadata endpoints are mounted; no zip download endpoint.
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/workflows/release-rolling.yml/runs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "workflow_runs": [{ "id": 100 }]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/runs/100/artifacts"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "artifacts": [
                    { "id": 10, "name": "mediapm-platforms", "expired": false, "updated_at": "2027-01-01T00:00:00Z" }
                ]
            })))
            .mount(&server)
            .await;

        let (cache, _tmp) = open_cache().await;
        let cache_key = "https://api.github.com/repos/polyipseity/mediapm/actions/artifacts/10/zip#mediapm-x86_64-unknown-linux-musl@2027-01-01T00:00:00Z";
        cache.store_bytes("default", cache_key, &zip_bytes).await;

        let (_guard, prev) = set_api_base(&server);
        let resolver = ToolPayloadResolver {
            profile: PayloadBuildProfile::Debug,
            github_token: None,
            generator: None,
            cache: Some(&cache),
            cache_domain: "default",
        };
        let result = resolver.resolve(&artifact_stage(member)).await;
        restore_api_base(prev);

        let result = result.expect("resolve should succeed").expect("artifact should be found");
        assert_eq!(result.bytes, b"cached-payload");
        assert!(result.cached, "cache hit should report cached=true");
        assert_eq!(result.actual_url.as_deref(), Some(cache_key));

        // Touch should not error and should keep the entry present (behavioral smoke check).
        let touched = cache.lookup_bytes("default", cache_key).await;
        assert!(touched.is_some(), "touched cache entry should still be present");
        cache.shutdown().await;
    }

    #[tokio::test]
    async fn resolver_artifact_410_errors_clearly() {
        let server = MockServer::start().await;
        let member = "mediapm-x86_64-unknown-linux-musl";
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/workflows/release-rolling.yml/runs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "workflow_runs": [{ "id": 100 }]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/runs/100/artifacts"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "artifacts": [
                    { "id": 10, "name": "mediapm-platforms", "expired": false, "updated_at": "2027-01-01T00:00:00Z" }
                ]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/artifacts/10/zip"))
            .respond_with(ResponseTemplate::new(410))
            .mount(&server)
            .await;

        let (_guard, prev) = set_api_base(&server);
        let resolver = ToolPayloadResolver {
            profile: PayloadBuildProfile::Debug,
            github_token: None,
            generator: None,
            cache: None,
            cache_domain: "default",
        };
        let err = resolver.resolve(&artifact_stage(member)).await.expect_err("410 should error");
        restore_api_base(prev);

        assert!(err.contains("410"), "error should mention 410: {err}");
        assert!(err.contains("expired"), "error should mention expired: {err}");
        assert!(err.contains("10"), "error should name artifact id: {err}");
        assert!(err.contains("100"), "error should name run id: {err}");
    }

    #[tokio::test]
    async fn resolver_artifact_metadata_expired_errors_clearly() {
        let server = MockServer::start().await;
        let member = "mediapm-x86_64-unknown-linux-musl";
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/workflows/release-rolling.yml/runs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "workflow_runs": [{ "id": 100 }]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/polyipseity/mediapm/actions/runs/100/artifacts"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "artifacts": [
                    { "id": 10, "name": "mediapm-platforms", "expired": true, "updated_at": "2027-01-01T00:00:00Z" }
                ]
            })))
            .mount(&server)
            .await;

        let (_guard, prev) = set_api_base(&server);
        let resolver = ToolPayloadResolver {
            profile: PayloadBuildProfile::Debug,
            github_token: None,
            generator: None,
            cache: None,
            cache_domain: "default",
        };
        let err = resolver
            .resolve(&artifact_stage(member))
            .await
            .expect_err("metadata-expired artifact should error");
        restore_api_base(prev);

        assert!(err.contains("410"), "error should mention 410: {err}");
        assert!(err.contains("expired"), "error should mention expired: {err}");
        assert!(err.contains("10"), "error should name artifact id: {err}");
        assert!(err.contains("100"), "error should name run id: {err}");
    }

    #[tokio::test]
    async fn resolver_generation_calls_generator_and_returns_uncached() {
        let generator = ToolPayloadGenerator::new(|tool_id, os, arch| {
            Ok(format!("{tool_id}:{os}:{arch}").into_bytes())
        });
        let resolver = ToolPayloadResolver {
            profile: PayloadBuildProfile::Debug,
            github_token: None,
            generator: Some(&generator),
            cache: None,
            cache_domain: "default",
        };
        let result = resolver
            .resolve(&ExternalPayloadStage::Generated {
                tool_id: "media-tagger".to_string(),
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
            })
            .await
            .expect("generation should succeed")
            .expect("generator should produce bytes");
        assert_eq!(result.bytes, b"media-tagger:linux:x86_64");
        assert_eq!(result.actual_url.as_deref(), Some("generated://media-tagger/linux/x86_64"));
        assert!(!result.cached);
    }

    #[tokio::test]
    async fn release_profile_resolver_skips_generation_without_calling_generator() {
        let generator = ToolPayloadGenerator::new(|_, _, _| {
            panic!("generator must not run in release profile")
        });
        let resolver = ToolPayloadResolver {
            profile: PayloadBuildProfile::Release,
            github_token: None,
            generator: Some(&generator),
            cache: None,
            cache_domain: "default",
        };
        let result = resolver
            .resolve(&ExternalPayloadStage::Generated {
                tool_id: "media-tagger".to_string(),
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
            })
            .await
            .expect("release profile should skip generation");
        assert!(result.is_none());
    }

    #[test]
    fn debug_target_candidates_include_host_layout_for_host_platform() {
        let root = std::path::PathBuf::from("/tmp/fake-target");
        let host = mediapm_platforms::PLATFORMS
            .iter()
            .copied()
            .find(|p| p.os == std::env::consts::OS && p.arch == std::env::consts::ARCH)
            .expect("host platform must be supported");
        let candidates =
            super::debug_target_candidates_for_roots(host, std::slice::from_ref(&root));
        let exe = format!("mediapm{}", host.exe_suffix);
        assert_eq!(candidates[0], root.join("debug").join(&exe));
        assert!(
            candidates.iter().any(|p| p == &root.join(host.target_triple).join("debug").join(&exe)),
            "triple layout should also be checked: {candidates:?}"
        );
    }

    #[test]
    fn debug_target_candidates_skip_host_layout_for_non_host_platform() {
        let root = std::path::PathBuf::from("/tmp/fake-target");
        let host = (std::env::consts::OS, std::env::consts::ARCH);
        let Some(non_host) =
            mediapm_platforms::PLATFORMS.iter().copied().find(|p| (p.os, p.arch) != host)
        else {
            return;
        };
        let candidates =
            super::debug_target_candidates_for_roots(non_host, std::slice::from_ref(&root));
        let exe = format!("mediapm{}", non_host.exe_suffix);
        assert_eq!(candidates, vec![root.join(non_host.target_triple).join("debug").join(&exe)]);
    }

    #[test]
    fn target_root_from_example_exe_finds_workspace_target() {
        let exe = std::path::PathBuf::from("/repo/target/debug/examples/mediapm_demo_online");
        assert_eq!(
            super::target_root_from_exe(&exe),
            Some(std::path::PathBuf::from("/repo/target"))
        );
        let exe = std::path::PathBuf::from("/repo/target/aarch64-apple-darwin/debug/mediapm");
        assert_eq!(
            super::target_root_from_exe(&exe),
            Some(std::path::PathBuf::from("/repo/target"))
        );
    }

    #[test]
    fn build_candidates_debug_profile_uses_host_debug_binary() {
        let _env = crate::example_isolation::lock_process_env();
        let prev = std::env::var_os("CARGO_TARGET_DIR");
        // SAFETY: process env lock is held.
        unsafe {
            std::env::remove_var("CARGO_TARGET_DIR");
        }
        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("target");
        let host = mediapm_platforms::PLATFORMS
            .iter()
            .copied()
            .find(|p| p.os == std::env::consts::OS && p.arch == std::env::consts::ARCH)
            .expect("host platform must be supported");
        let exe_name = format!("mediapm{}", host.exe_suffix);
        let host_bin = root.join("debug").join(&exe_name);
        std::fs::create_dir_all(host_bin.parent().expect("parent")).expect("mkdir");
        std::fs::write(&host_bin, b"bin").expect("write");

        let current_exe = root.join("debug").join("examples").join("mediapm_demo_online");
        let candidates = super::build_candidates(
            "media-tagger",
            &current_exe,
            super::PayloadBuildProfile::Debug,
            host,
            false,
        );
        // SAFETY: process env lock is held.
        unsafe {
            match prev {
                Some(v) => std::env::set_var("CARGO_TARGET_DIR", v),
                None => std::env::remove_var("CARGO_TARGET_DIR"),
            }
        }
        let local_paths: Vec<_> = candidates
            .iter()
            .filter_map(|c| match c {
                PayloadCandidate::LocalFile { path } => Some(path.clone()),
                _ => None,
            })
            .collect();
        assert!(
            local_paths.contains(&host_bin),
            "host debug binary should be a local candidate: {candidates:?}"
        );
        let fetch_idx = candidates
            .iter()
            .position(|c| matches!(c, PayloadCandidate::Fetch { .. }))
            .expect("fetch candidate");
        let bin_idx = candidates
            .iter()
            .position(|c| matches!(c, PayloadCandidate::LocalFile { path } if path == &host_bin))
            .expect("host binary candidate");
        assert!(bin_idx < fetch_idx, "debug binary should be tried before fetch: {candidates:?}");
    }

    #[test]
    fn release_profile_omits_debug_and_generated_candidates() {
        let _env = crate::example_isolation::lock_process_env();
        let prev = std::env::var_os("CARGO_TARGET_DIR");
        // SAFETY: process env lock is held.
        unsafe {
            std::env::remove_var("CARGO_TARGET_DIR");
        }
        let temp = tempfile::tempdir().expect("tempdir");
        let root = temp.path().join("target");
        let host = mediapm_platforms::PLATFORMS
            .iter()
            .copied()
            .find(|p| p.os == std::env::consts::OS && p.arch == std::env::consts::ARCH)
            .expect("host platform must be supported");
        let exe_name = format!("mediapm{}", host.exe_suffix);
        let host_bin = root.join("debug").join(&exe_name);
        std::fs::create_dir_all(host_bin.parent().expect("parent")).expect("mkdir");
        std::fs::write(&host_bin, b"bin").expect("write");
        let current_exe = root.join("debug").join("examples").join("mediapm_demo_online");
        let candidates = super::build_candidates(
            "media-tagger",
            &current_exe,
            super::PayloadBuildProfile::Release,
            host,
            true,
        );
        // SAFETY: process env lock is held.
        unsafe {
            match prev {
                Some(v) => std::env::set_var("CARGO_TARGET_DIR", v),
                None => std::env::remove_var("CARGO_TARGET_DIR"),
            }
        }
        assert!(
            !candidates
                .iter()
                .any(|c| matches!(c, PayloadCandidate::LocalFile { path } if path == &host_bin))
        );
        assert!(!candidates.iter().any(|c| matches!(
            c,
            PayloadCandidate::External {
                stage: ExternalPayloadStage::GithubActionsArtifact { .. }
            }
        )));
        assert!(!candidates.iter().any(|c| matches!(
            c,
            PayloadCandidate::External { stage: ExternalPayloadStage::Generated { .. } }
        )));
    }
}

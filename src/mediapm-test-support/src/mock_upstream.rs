//! A local stand-in for the four upstream hosts the provider layer fetches from.
//!
//! One [`wiremock::MockServer`] answers every host's paths, because the paths
//! the four seams lead to do not overlap: the GitHub REST API is under
//! `/repos/…`, a GitHub release asset under `/{owner}/{repo}/releases/…`,
//! martin-riedl's under `/redirect/…` and `/download/…`, and jellyfin's under
//! `/files/ffmpeg/macos/…`. A test therefore points all four seams at
//! [`MockUpstream::base`] and mounts only the routes its tool resolves.
//!
//! Every mount helper writes the shape the provider actually parses, which is
//! narrower than a real upstream's response: the GitHub release document needs
//! `tag_name` and `assets[].name`, the tag-ref document needs
//! `object.type == "commit"` and `object.sha`, and the jellyfin index needs
//! `href="latest-{N}.x/"` links for the numeric line comparison.

use parking_lot::ReentrantMutex;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::seams::{self, SeamGuard};
use crate::stub_payload::StubAsset;

/// The tag the mocked yt-dlp release reports.
pub const STUB_YT_DLP_TAG: &str = "2026.01.01";

/// The tag the mocked deno release reports.
pub const STUB_DENO_TAG: &str = "v2.5.0";

/// The tag the mocked rsgain release reports.
///
/// rsgain tags carry a leading `v` that the provider strips before building
/// the versioned asset names, so this fixture exercises that strip.
pub const STUB_RSGAIN_TAG: &str = "v3.7.0";

/// The tag the mocked sd release reports.
pub const STUB_SD_TAG: &str = "v1.1.0";

/// The commit hash every mocked GitHub tag ref reports as its object.
///
/// The value is arbitrary: it becomes the tool's canonical version, which is
/// compared as a string and never parsed.
///
/// A tool whose composite version is asserted as carrying its *own* version
/// needs a value of its own; see [`STUB_DENO_COMMIT_SHA`].
pub const STUB_COMMIT_SHA: &str = "0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f";

/// The commit hash the mocked `deno` tag ref reports, deliberately not
/// [`STUB_COMMIT_SHA`].
///
/// deno and yt-dlp are both tagged releases whose canonical version is their
/// commit hash, so sharing one value would make a composite version's deno
/// segment indistinguishable from the requester's own version: an assertion
/// that a dependency carries its own version would then pass even if it carried
/// the requester's. The value is otherwise arbitrary.
pub const STUB_DENO_COMMIT_SHA: &str = "1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e";

/// The `FFmpeg-Builds` autobuild tag the mocked releases list names.
pub const STUB_AUTOBUILD_TAG: &str = "autobuild-2026-01-01-12-00";

/// The martin-riedl build id the mocked permalink redirects to.
///
/// martin-riedl publishes one build id for both macOS architectures, so both
/// permalinks redirect to a path carrying this id.
pub const STUB_MARTIN_RIEDL_BUILD_ID: &str = "1767225600_N-127260-g7bc3576910";

/// The jellyfin build line the mocked repository index names.
pub const STUB_JELLYFIN_LINE: &str = "latest-10.x";

/// The jellyfin version the mocked archive names carry.
pub const STUB_JELLYFIN_VERSION: &str = "7.1.1";

/// The architecture label the provider resolves for sources that publish one universal artifact per OS.
fn host_arch_label() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "aarch64",
        _ => "x86_64",
    }
}

/// Builds one bare-binary asset whose bytes name the tool and the slot.
#[must_use]
pub fn binary_asset(name: &str, tool: &str, slot: &str) -> StubAsset {
    StubAsset { name: name.to_string(), bytes: format!("{tool} stub for {slot}\n").into_bytes() }
}

/// A `wiremock` server standing in for the four upstream hosts.
pub struct MockUpstream {
    /// The server every mounted route is attached to.
    server: MockServer,
}

impl MockUpstream {
    /// Starts a server with no routes mounted.
    pub async fn start() -> Self {
        Self { server: MockServer::start().await }
    }

    /// The underlying server, for a route this type does not mount.
    #[must_use]
    pub fn server(&self) -> &MockServer {
        &self.server
    }

    /// The base URL every seam is pointed at.
    #[must_use]
    pub fn base(&self) -> String {
        self.server.uri()
    }

    /// The GitHub REST API base to install as a seam.
    #[must_use]
    pub fn github_api_base(&self) -> String {
        self.server.uri()
    }

    /// The GitHub release-download base to install as a seam.
    #[must_use]
    pub fn github_download_base(&self) -> String {
        self.server.uri()
    }

    /// The martin-riedl base to install as a seam.
    #[must_use]
    pub fn martin_riedl_base(&self) -> String {
        self.server.uri()
    }

    /// The jellyfin repository base to install as a seam.
    #[must_use]
    pub fn jellyfin_base(&self) -> String {
        self.server.uri()
    }

    /// Every seam variable paired with this server's base URL.
    #[must_use]
    pub fn seam_pairs(&self) -> Vec<(&'static str, String)> {
        seams::seam_pairs(&self.server.uri())
    }

    /// Points every seam at this server under `lock`.
    ///
    /// The lock is a required parameter, so a caller that already owns a mutex
    /// names it rather than silently taking a second one; pass
    /// [`seams::env_lock`] when the consuming crate has no lock of its own.
    #[must_use]
    pub fn all_seams(&self, lock: &'static ReentrantMutex<()>) -> SeamGuard<'static> {
        SeamGuard::all_seams(lock, &self.server.uri())
    }

    /// Mounts one GitHub release: its latest endpoint, its release-by-tag
    /// document, its tag ref, and both download paths for every asset.
    ///
    /// The tag ref reports `type: "commit"`, so the provider reads `sha`
    /// directly rather than dereferencing an annotated tag.
    pub async fn mount_github_release(
        &self,
        owner: &str,
        repo: &str,
        tag: &str,
        commit_sha: &str,
        assets: &[StubAsset],
    ) {
        let base = self.server.uri();

        Mock::given(method("GET"))
            .and(path(format!("/repos/{owner}/{repo}/releases/latest")))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "tag_name": tag })),
            )
            .mount(&self.server)
            .await;

        let asset_documents: Vec<serde_json::Value> = assets
            .iter()
            .map(|asset| {
                serde_json::json!({
                    "name": asset.name,
                    "browser_download_url": format!(
                        "{base}/{owner}/{repo}/releases/download/{tag}/{}",
                        asset.name
                    ),
                })
            })
            .collect();
        Mock::given(method("GET"))
            .and(path(format!("/repos/{owner}/{repo}/releases/tags/{tag}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "tag_name": tag,
                "assets": asset_documents,
            })))
            .mount(&self.server)
            .await;

        Mock::given(method("GET"))
            .and(path(format!("/repos/{owner}/{repo}/git/refs/tags/{tag}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "object": { "type": "commit", "sha": commit_sha },
            })))
            .mount(&self.server)
            .await;

        for asset in assets {
            let pinned = format!("/{owner}/{repo}/releases/download/{tag}/{}", asset.name);
            let latest = format!("/{owner}/{repo}/releases/latest/download/{}", asset.name);
            for route in [pinned, latest] {
                Mock::given(method("GET"))
                    .and(path(route))
                    .respond_with(ResponseTemplate::new(200).set_body_bytes(asset.bytes.clone()))
                    .mount(&self.server)
                    .await;
            }
        }
    }

    /// Mounts the GitHub releases list, newest first.
    ///
    /// The provider requests it as `/releases?per_page=10`; the matcher
    /// compares paths only, so the query string needs no separate route.
    pub async fn mount_github_release_list(&self, owner: &str, repo: &str, tags: &[&str]) {
        let releases: Vec<serde_json::Value> =
            tags.iter().map(|tag| serde_json::json!({ "tag_name": tag })).collect();

        Mock::given(method("GET"))
            .and(path(format!("/repos/{owner}/{repo}/releases")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!(releases)))
            .mount(&self.server)
            .await;
    }

    /// Mounts the martin-riedl macOS chain: a permalink that redirects to a
    /// versioned download, and that download itself.
    ///
    /// The redirect target is absolute and points back at this same server, so
    /// a client that follows it proves the whole seam path rather than only the
    /// first hop.
    pub async fn mount_martin_riedl(
        &self,
        arch_label: &str,
        channel: &str,
        build_id: &str,
        payload: &[u8],
    ) {
        let versioned = format!("/download/macos/{arch_label}/{build_id}/ffmpeg.zip");
        let location = format!("{}{versioned}", self.server.uri());

        Mock::given(method("GET"))
            .and(path(format!("/redirect/latest/macos/{arch_label}/{channel}/ffmpeg.zip")))
            .respond_with(ResponseTemplate::new(302).insert_header("location", location.as_str()))
            .mount(&self.server)
            .await;

        Mock::given(method("GET"))
            .and(path(versioned))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(payload.to_vec()))
            .mount(&self.server)
            .await;
    }

    /// Mounts the jellyfin macOS fallback: the directory index, one
    /// architecture's pointer file, and the archive that pointer names.
    ///
    /// The index also names a lower `latest-{N}.x` line, so a reader that picks
    /// the numerically highest line is exercised rather than merely satisfied.
    pub async fn mount_jellyfin(
        &self,
        line: &str,
        arch_dir: &str,
        file_token: &str,
        archive_name: &str,
        payload: &[u8],
    ) {
        let index = format!(
            "<html><body><pre><a href=\"latest-9.x/\">latest-9.x/</a>\n\
             <a href=\"{line}/\">{line}/</a>\n</pre></body></html>"
        );
        Mock::given(method("GET"))
            .and(path("/files/ffmpeg/macos/"))
            .respond_with(ResponseTemplate::new(200).set_body_string(index))
            .mount(&self.server)
            .await;

        Mock::given(method("GET"))
            .and(path(format!("/files/ffmpeg/macos/{line}/{arch_dir}/{file_token}-gpl.txt")))
            .respond_with(ResponseTemplate::new(200).set_body_string(archive_name))
            .mount(&self.server)
            .await;

        Mock::given(method("GET"))
            .and(path(format!("/files/ffmpeg/macos/{line}/{arch_dir}/{archive_name}")))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(payload.to_vec()))
            .mount(&self.server)
            .await;
    }

    /// Mounts GitHub release metadata (latest, release-by-tag, and tag ref) without mounting
    /// any asset download route.
    ///
    /// The release-by-tag document lists `asset_names` so providers can resolve asset names and
    /// URLs. Download URLs point at this server but are intentionally not mounted, so payload
    /// fetches return 404 and the generic generation stage can supply bytes.
    pub async fn mount_github_release_metadata(
        &self,
        owner: &str,
        repo: &str,
        tag: &str,
        commit_sha: &str,
        asset_names: &[&str],
    ) {
        let base = self.server.uri();

        Mock::given(method("GET"))
            .and(path(format!("/repos/{owner}/{repo}/releases/latest")))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "tag_name": tag })),
            )
            .mount(&self.server)
            .await;

        let asset_documents: Vec<serde_json::Value> = asset_names
            .iter()
            .map(|name| {
                serde_json::json!({
                    "name": name,
                    "browser_download_url": format!(
                        "{base}/{owner}/{repo}/releases/download/{tag}/{name}"
                    ),
                })
            })
            .collect();
        Mock::given(method("GET"))
            .and(path(format!("/repos/{owner}/{repo}/releases/tags/{tag}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "tag_name": tag,
                "assets": asset_documents,
            })))
            .mount(&self.server)
            .await;

        Mock::given(method("GET"))
            .and(path(format!("/repos/{owner}/{repo}/git/refs/tags/{tag}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "object": { "type": "commit", "sha": commit_sha },
            })))
            .mount(&self.server)
            .await;
    }

    /// Mounts the martin-riedl macOS redirect metadata without mounting the versioned download.
    pub async fn mount_martin_riedl_metadata(
        &self,
        arch_label: &str,
        channel: &str,
        build_id: &str,
    ) {
        let versioned = format!("/download/macos/{arch_label}/{build_id}/ffmpeg.zip");
        let location = format!("{}{versioned}", self.server.uri());

        Mock::given(method("GET"))
            .and(path(format!("/redirect/latest/macos/{arch_label}/{channel}/ffmpeg.zip")))
            .respond_with(ResponseTemplate::new(302).insert_header("location", location.as_str()))
            .mount(&self.server)
            .await;
    }

    /// Mounts the jellyfin macOS metadata (index + pointer) without mounting the archive download.
    pub async fn mount_jellyfin_metadata(
        &self,
        line: &str,
        arch_dir: &str,
        file_token: &str,
        archive_name: &str,
    ) {
        let index = format!(
            "<html><body><pre><a href=\"latest-9.x/\">latest-9.x/</a>\n\
             <a href=\"{line}/\">{line}/</a>\n</pre></body></html>"
        );
        Mock::given(method("GET"))
            .and(path("/files/ffmpeg/macos/"))
            .respond_with(ResponseTemplate::new(200).set_body_string(index))
            .mount(&self.server)
            .await;

        Mock::given(method("GET"))
            .and(path(format!("/files/ffmpeg/macos/{line}/{arch_dir}/{file_token}-gpl.txt")))
            .respond_with(ResponseTemplate::new(200).set_body_string(archive_name))
            .mount(&self.server)
            .await;
    }

    /// Mounts yt-dlp release metadata without payload downloads.
    pub async fn mount_yt_dlp_metadata(&self) {
        self.mount_github_release_metadata(
            "yt-dlp",
            "yt-dlp",
            STUB_YT_DLP_TAG,
            STUB_COMMIT_SHA,
            &["yt-dlp.exe", "yt-dlp_macos", "yt-dlp_linux"],
        )
        .await;
    }

    /// Mounts deno release metadata without payload downloads.
    pub async fn mount_deno_metadata(&self) {
        let arch = host_arch_label();
        let macos = format!("deno-{arch}-apple-darwin.zip");
        let linux = format!("deno-{arch}-unknown-linux-gnu.zip");
        self.mount_github_release_metadata(
            "denoland",
            "deno",
            STUB_DENO_TAG,
            STUB_DENO_COMMIT_SHA,
            &["deno-x86_64-pc-windows-msvc.zip", &macos, &linux],
        )
        .await;
    }

    /// Mounts rsgain release metadata without payload downloads.
    pub async fn mount_rsgain_metadata(&self) {
        let version = STUB_RSGAIN_TAG.strip_prefix('v').unwrap_or(STUB_RSGAIN_TAG);
        let win = format!("rsgain-{version}-win64.zip");
        let mac = format!("rsgain-{version}-macOS-x86_64.zip");
        let linux = format!("rsgain-{version}-Linux.tar.xz");
        self.mount_github_release_metadata(
            "complexlogic",
            "rsgain",
            STUB_RSGAIN_TAG,
            STUB_COMMIT_SHA,
            &[&win, &mac, &linux],
        )
        .await;
    }

    /// Mounts sd release metadata without payload downloads.
    pub async fn mount_sd_metadata(&self) {
        let arch = host_arch_label();
        let tag = STUB_SD_TAG;
        let win = format!("sd-{tag}-x86_64-pc-windows-msvc.zip");
        let mac = format!("sd-{tag}-{arch}-apple-darwin.tar.gz");
        let linux = format!("sd-{tag}-x86_64-unknown-linux-gnu.tar.gz");
        self.mount_github_release_metadata(
            "chmln",
            "sd",
            STUB_SD_TAG,
            STUB_COMMIT_SHA,
            &[&win, &mac, &linux],
        )
        .await;
    }

    /// Mounts ffmpeg metadata without payload downloads.
    pub async fn mount_ffmpeg_metadata(&self) {
        self.mount_github_release_list("FFmpeg-Builds", "FFmpeg-Builds", &[STUB_AUTOBUILD_TAG])
            .await;
        self.mount_github_release_metadata(
            "FFmpeg-Builds",
            "FFmpeg-Builds",
            STUB_AUTOBUILD_TAG,
            STUB_COMMIT_SHA,
            &[
                "ffmpeg-master-latest-win64-gpl-shared.zip",
                "ffmpeg-master-latest-win64-gpl.zip",
                "ffmpeg-master-latest-linux64-gpl-shared.tar.xz",
                "ffmpeg-master-latest-linux64-gpl.tar.xz",
            ],
        )
        .await;

        for (_canonical, site_label) in [("aarch64", "arm64"), ("x86_64", "amd64")] {
            for channel in ["snapshot", "release"] {
                self.mount_martin_riedl_metadata(site_label, channel, STUB_MARTIN_RIEDL_BUILD_ID)
                    .await;
            }
        }

        for (_canonical, site_dir, site_token) in
            [("aarch64", "arm64", "macarm64"), ("x86_64", "x86_64", "mac64")]
        {
            let archive =
                format!("jellyfin-ffmpeg_{STUB_JELLYFIN_VERSION}_portable_{site_token}-gpl.tar.xz");
            self.mount_jellyfin_metadata(STUB_JELLYFIN_LINE, site_dir, site_token, &archive).await;
        }
    }

    /// Mounts metadata for every managed tool's upstream without mounting payload download routes.
    ///
    /// Providers can resolve versions and asset names from these routes. Payload URLs return 404,
    /// so provisioning must supply bytes through the generic generation stage.
    pub async fn mount_managed_tool_metadata(&self) {
        self.mount_yt_dlp_metadata().await;
        self.mount_deno_metadata().await;
        self.mount_rsgain_metadata().await;
        self.mount_sd_metadata().await;
        self.mount_ffmpeg_metadata().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fetches `url` with a client that follows redirects, returning the body
    /// and the final URL the response came from.
    async fn fetch_following_redirects(url: &str) -> (Vec<u8>, String) {
        let response = reqwest::Client::new().get(url).send().await.expect("the mock answers");
        assert!(response.status().is_success(), "{url} answered {}", response.status());
        let final_url = response.url().to_string();
        let body = response.bytes().await.expect("response body").to_vec();
        (body, final_url)
    }

    /// Fetches `url` and parses the body as JSON.
    ///
    /// The workspace's `reqwest` does not enable its `json` feature, so the
    /// body is parsed here rather than through `Response::json`.
    async fn fetch_json(url: &str) -> serde_json::Value {
        let response = reqwest::get(url).await.expect("the mock answers");
        assert!(response.status().is_success(), "{url} answered {}", response.status());
        let bytes = response.bytes().await.expect("response body");
        serde_json::from_slice(&bytes).expect("the body is JSON")
    }

    /// Fetches `url` and returns the body as text.
    async fn fetch_text(url: &str) -> String {
        let response = reqwest::get(url).await.expect("the mock answers");
        assert!(response.status().is_success(), "{url} answered {}", response.status());
        response.text().await.expect("response body")
    }

    /// One asset to mount, so each test states its payload once.
    fn asset(name: &str, bytes: &[u8]) -> StubAsset {
        StubAsset { name: name.to_string(), bytes: bytes.to_vec() }
    }

    /// Every GitHub endpoint a provider requests answers with the shape the
    /// provider parses, on both the pinned and the latest download path.
    #[tokio::test]
    async fn the_mock_answers_every_github_endpoint_a_provider_requests() {
        let mock = MockUpstream::start().await;
        mock.mount_github_release(
            "yt-dlp",
            "yt-dlp",
            "2025.07.15",
            "c0ffee",
            &[asset("yt-dlp.exe", b"windows bytes"), asset("yt-dlp_linux", b"linux bytes")],
        )
        .await;
        let api = mock.github_api_base();
        let download = mock.github_download_base();

        let latest = fetch_json(&format!("{api}/repos/yt-dlp/yt-dlp/releases/latest")).await;
        assert_eq!(latest["tag_name"], "2025.07.15");

        let by_tag =
            fetch_json(&format!("{api}/repos/yt-dlp/yt-dlp/releases/tags/2025.07.15")).await;
        assert_eq!(by_tag["tag_name"], "2025.07.15");
        assert_eq!(by_tag["assets"][0]["name"], "yt-dlp.exe");
        assert_eq!(by_tag["assets"][1]["name"], "yt-dlp_linux");

        let tag_ref =
            fetch_json(&format!("{api}/repos/yt-dlp/yt-dlp/git/refs/tags/2025.07.15")).await;
        assert_eq!(tag_ref["object"]["type"], "commit");
        assert_eq!(tag_ref["object"]["sha"], "c0ffee");

        let (pinned, _) = fetch_following_redirects(&format!(
            "{download}/yt-dlp/yt-dlp/releases/download/2025.07.15/yt-dlp.exe"
        ))
        .await;
        assert_eq!(pinned, b"windows bytes");

        let (latest_asset, _) = fetch_following_redirects(&format!(
            "{download}/yt-dlp/yt-dlp/releases/latest/download/yt-dlp_linux"
        ))
        .await;
        assert_eq!(latest_asset, b"linux bytes");
    }

    /// The releases list answers, which is what the `FFmpeg-Builds` autobuild
    /// tag resolution reads.
    #[tokio::test]
    async fn the_mock_answers_the_releases_list_with_its_query_string() {
        let mock = MockUpstream::start().await;
        mock.mount_github_release_list(
            "FFmpeg-Builds",
            "FFmpeg-Builds",
            &["autobuild-2026-01-01-12-00", "autobuild-2025-12-01-12-00"],
        )
        .await;

        let releases = fetch_json(&format!(
            "{}/repos/FFmpeg-Builds/FFmpeg-Builds/releases?per_page=10",
            mock.github_api_base()
        ))
        .await;

        assert_eq!(releases.as_array().expect("array").len(), 2);
        assert_eq!(releases[0]["tag_name"], "autobuild-2026-01-01-12-00");
    }

    /// A permalink answers a self-directed redirect that a following client
    /// lands on, which is how the resolve probe learns the macOS leg.
    #[tokio::test]
    async fn the_mock_follows_its_own_redirect() {
        let mock = MockUpstream::start().await;
        let build_id = "1759500000_N-127260-g7bc3576910";
        mock.mount_martin_riedl("arm64", "snapshot", build_id, b"macos payload").await;

        let (body, final_url) = fetch_following_redirects(&format!(
            "{}/redirect/latest/macos/arm64/snapshot/ffmpeg.zip",
            mock.martin_riedl_base()
        ))
        .await;

        assert_eq!(body, b"macos payload");
        assert!(
            final_url.ends_with(&format!("/download/macos/arm64/{build_id}/ffmpeg.zip")),
            "the redirect must land on the versioned download, got {final_url}"
        );
        assert!(
            final_url.starts_with(&mock.base()),
            "the redirect must stay on the mock server, got {final_url}"
        );
    }

    /// The jellyfin index, pointer file and archive all answer, and the index
    /// names the requested line alongside a lower one.
    #[tokio::test]
    async fn the_mock_answers_the_jellyfin_index_pointer_and_archive() {
        let mock = MockUpstream::start().await;
        mock.mount_jellyfin(
            "latest-10.x",
            "arm64",
            "macarm64",
            "jellyfin-ffmpeg_7.1.1_portable_macarm64-gpl.tar.xz",
            b"jellyfin payload",
        )
        .await;
        let base = mock.jellyfin_base();

        let index = fetch_text(&format!("{base}/files/ffmpeg/macos/")).await;
        assert!(index.contains("href=\"latest-10.x/\""), "index must name the requested line");
        assert!(index.contains("href=\"latest-9.x/\""), "index must offer a lower line too");

        let pointer =
            fetch_text(&format!("{base}/files/ffmpeg/macos/latest-10.x/arm64/macarm64-gpl.txt"))
                .await;
        assert_eq!(pointer, "jellyfin-ffmpeg_7.1.1_portable_macarm64-gpl.tar.xz");

        let archive = reqwest::get(format!(
            "{base}/files/ffmpeg/macos/latest-10.x/arm64/jellyfin-ffmpeg_7.1.1_portable_macarm64-gpl.tar.xz"
        ))
        .await
        .expect("archive answers")
        .bytes()
        .await
        .expect("archive body");
        assert_eq!(archive.as_ref(), b"jellyfin payload");
    }

    /// Every accessor reports one base, because one server answers all four
    /// hosts' paths.
    #[test]
    fn every_seam_accessor_reports_the_same_base() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        runtime.block_on(async {
            let mock = MockUpstream::start().await;
            assert_eq!(mock.github_api_base(), mock.base());
            assert_eq!(mock.github_download_base(), mock.base());
            assert_eq!(mock.martin_riedl_base(), mock.base());
            assert_eq!(mock.jellyfin_base(), mock.base());
            assert_eq!(mock.seam_pairs().len(), seams::ALL_SEAMS.len());
            for (name, value) in mock.seam_pairs() {
                assert_eq!(value, mock.base(), "{name} must point at the mock");
            }
        });
    }

    /// Pointing every seam at the mock installs all four variables and removes
    /// them again, which is the whole scope a hermetic test runs in.
    #[test]
    fn all_seams_installs_and_restores_every_variable() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        runtime.block_on(async {
            let mock = MockUpstream::start().await;
            let base = mock.base();
            {
                let _guard = mock.all_seams(seams::env_lock());
                for name in seams::ALL_SEAMS {
                    assert_eq!(std::env::var(name).expect("seam installed"), base);
                }
            }
            for name in seams::ALL_SEAMS {
                assert!(seams::read_under_lock(name).is_none(), "{name} must be removed again");
            }
        });
    }
}

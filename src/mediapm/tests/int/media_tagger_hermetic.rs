//! Hermetic media-tagger metadata-stage tests over a mocked network.
//!
//! Each test drives the public `run_internal_media_tagger` entry point against
//! local `wiremock` servers, so the metadata fetch, cover-art discovery, and
//! `FFmetadata` write are exercised end to end without touching the real
//! `MusicBrainz` or Cover Art Archive hosts. Both endpoints are injected through
//! options — the same seam production uses — which is the reason these tests
//! can pin the traffic to loopback.

#![cfg(feature = "media-tagger")]

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use mediapm::auth::store::{AcoustIdCredential, AuthFile, AuthServices, save_auth_file};
use mediapm::builtins::media_tagger::{
    DEFAULT_ACOUSTID_ENDPOINT, DEFAULT_ARTISTS_GENRES, DEFAULT_CA_PROVIDERS,
    DEFAULT_CAA_APPROVED_ONLY, DEFAULT_CAA_IMAGE_SIZE, DEFAULT_CACHE_EXPIRY_SECONDS,
    DEFAULT_COVER_ART_SLOT_COUNT, DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
    DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID, DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ,
    DEFAULT_ENABLE_RATINGS, DEFAULT_ENABLE_TAG_SAVING, DEFAULT_FOLKSONOMY_TAGS,
    DEFAULT_PRESERVE_EXISTING_IMAGES, DEFAULT_RELEASE_ARS, DEFAULT_SAVE_IMAGES_TO_TAGS,
    DEFAULT_STANDALONE_ARTIST_GENRES, DEFAULT_TRACK_ARS, InternalMediaTaggerOptions,
    MUSICBRAINZ_FETCH_ATTEMPTS, MetadataSelection, run_internal_media_tagger,
};

#[derive(Clone)]
struct CapturingLogWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for CapturingLogWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log buffer").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A valid recording MBID the mock server serves and the run requests.
const RECORDING_MBID: &str = "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae";
/// A valid release MBID the recording's embedded release points to.
const RELEASE_MBID: &str = "11111111-1111-1111-1111-111111111111";
/// A valid release-group MBID the release points to.
const GROUP_MBID: &str = "22222222-2222-2222-2222-222222222222";
/// A valid artist MBID the artist credits point to.
const ARTIST_MBID: &str = "33d21b86-dc54-47b2-9258-92d5b42c99a1";
/// A loopback endpoint with no listener, for runs that fail before the
/// cover-art phase: no archive request can ever leave the host.
const UNREACHABLE_CAA_ENDPOINT: &str = "http://127.0.0.1:9";

/// Builds base options for one hermetic run: a recording MBID override (which
/// skips the `AcoustID` fingerprint path, so no input media or ffmpeg are
/// needed), strict identification, and no cover art.
///
/// The output sits one directory below `workspace` so the cover-art slot
/// artifacts resolve under the same temporary tree.
fn hermetic_options(
    workspace: &Path,
    musicbrainz_endpoint: &str,
    caa_endpoint: &str,
) -> InternalMediaTaggerOptions {
    InternalMediaTaggerOptions {
        input_path: None,
        output_path: workspace.join("out").join("output.ffmetadata"),
        acoustid_endpoint: DEFAULT_ACOUSTID_ENDPOINT.to_string(),
        musicbrainz_endpoint: musicbrainz_endpoint.to_string(),
        caa_endpoint: caa_endpoint.to_string(),
        cache_dir: Some(workspace.join("cache")),
        cache_index_schema_file: None,
        cache_expiry_seconds: DEFAULT_CACHE_EXPIRY_SECONDS,
        use_cache: true,
        write_tags: mediapm::builtins::media_tagger::tags::WriteTags::default(),
        write_images: mediapm::builtins::media_tagger::images::WriteImages::default(),
        save_images_to_tags: DEFAULT_SAVE_IMAGES_TO_TAGS,
        embed_only_one_front_image: DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
        cover_art_slot_count: DEFAULT_COVER_ART_SLOT_COUNT,
        ca_providers: DEFAULT_CA_PROVIDERS.to_string(),
        caa_image_size: DEFAULT_CAA_IMAGE_SIZE.to_string(),
        caa_approved_only: DEFAULT_CAA_APPROVED_ONLY,
        preserve_existing_images: DEFAULT_PRESERVE_EXISTING_IMAGES,
        delete_tags: mediapm::builtins::media_tag_edit::DeleteTags::default(),
        delete_stream_tags: mediapm::builtins::media_tag_edit::DeleteStreamTags::default(),
        enable_tag_saving: DEFAULT_ENABLE_TAG_SAVING,
        enable_ratings: DEFAULT_ENABLE_RATINGS,
        release_ars: DEFAULT_RELEASE_ARS,
        track_ars: DEFAULT_TRACK_ARS,
        use_genres: false,
        only_my_genres: false,
        artists_genres: DEFAULT_ARTISTS_GENRES,
        folksonomy_tags: DEFAULT_FOLKSONOMY_TAGS,
        standalone_artist_genres: DEFAULT_STANDALONE_ARTIST_GENRES,
        max_genres: 5,
        min_genre_usage: 90,
        genres_filter: "-seen live\n-favorites\n-fixme\n-owned".to_string(),
        join_genres: String::new(),
        identifiers: mediapm::config::MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                mediapm::config::IdentifierIntent::Explicit(
                    mediapm::config::Mbid::parse(RECORDING_MBID).expect("valid MBID"),
                ),
            ),
            ..Default::default()
        },
        enable_logged_in_features_musicbrainz: DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ,
        enable_logged_in_features_acoustid: DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID,
        metadata_selection: MetadataSelection {
            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
        },
        auth_file: None,
    }
}

/// Builds options for the `AcoustID` autodetect path: a stub input reaches the
/// decode step when a key resolves, while a closed gate fails before it.
fn autodetect_options(
    workspace: &Path,
    auth_file: Option<&Path>,
    input: &Path,
) -> InternalMediaTaggerOptions {
    let mut options =
        hermetic_options(workspace, "http://127.0.0.1:9/ws/2", UNREACHABLE_CAA_ENDPOINT);
    options.input_path = Some(input.to_path_buf());
    options.identifiers = mediapm::config::MediaIdentifiers::default();
    options.auth_file = auth_file.map(Path::to_path_buf);
    options
}

/// The artist credit shared by the recording and release payloads.
fn artist_credit() -> serde_json::Value {
    serde_json::json!([
        {"name": "Test Artist", "joinphrase": "", "artist": {
            "id": ARTIST_MBID,
            "name": "Test Artist",
            "sort-name": "Artist, Test"
        }}
    ])
}

/// The recording payload in the real kebab-case ws/2 shape: artist credit,
/// ISRCs, first release date, and one embedded release whose id steers the
/// follow-up release fetch.
fn recording_json() -> serde_json::Value {
    serde_json::json!({
        "id": RECORDING_MBID,
        "title": "Test Recording",
        "artist-credit": artist_credit(),
        "isrcs": ["USUM71300001"],
        "first-release-date": "1987-07-27",
        "releases": [
            {"id": RELEASE_MBID, "title": "Test Album", "first-release-date": "1987-07-27"}
        ]
    })
}

/// The release payload in the real kebab-case ws/2 shape: date, barcode,
/// country, label info, release group, and one medium whose track points back
/// at the recording so the track position resolves.
fn release_json() -> serde_json::Value {
    serde_json::json!({
        "id": RELEASE_MBID,
        "title": "Test Album",
        "date": "1987-07-27",
        "country": "GB",
        "barcode": "0000000000000",
        "artist-credit": artist_credit(),
        "label-info": [
            {"catalog-number": "TEST 1", "label": {
                "id": "44e0cf0e-3f9c-4b0f-9d4a-6e0e0e0e0e0e",
                "name": "Test Label"
            }}
        ],
        "release-group": {"id": GROUP_MBID, "title": "Test Album"},
        "media": [
            {
                "id": "55555555-5555-5555-5555-555555555555",
                "format": "Vinyl",
                "position": 1,
                "track-count": 1,
                "disc-count": 1,
                "track-offset": 0,
                "tracks": [
                    {
                        "id": "66666666-6666-6666-6666-666666666666",
                        "title": "Test Recording",
                        "number": "1",
                        "position": 1,
                        "length": 1000,
                        "recording": {"id": RECORDING_MBID, "title": "Test Recording"}
                    }
                ]
            }
        ]
    })
}

/// Mounts a Cover Art Archive mock that serves no images for the release and
/// its release group.
///
/// A successful tag run reaches cover-art discovery even when a test is not
/// about images, because image-to-tag saving is on by default, and the default
/// provider list queries both entities. Empty image lists keep that phase on
/// loopback without changing the tags the run writes.
async fn mount_empty_cover_art_archive(server: &wiremock::MockServer) {
    for path in [format!("/release/{RELEASE_MBID}"), format!("/release-group/{GROUP_MBID}")] {
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path(path))
            .respond_with(
                wiremock::ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"images": []})),
            )
            .mount(server)
            .await;
    }
}

/// Mounts a `MusicBrainz` ws/2 mock that serves the recording and its release.
async fn mount_musicbrainz(server: &wiremock::MockServer) {
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path(format!("/ws/2/recording/{RECORDING_MBID}")))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(recording_json()))
        .mount(server)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path(format!("/ws/2/release/{RELEASE_MBID}")))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(release_json()))
        .mount(server)
        .await;
}

/// Parses an `FFmetadata` document into its global key/value map so assertions
/// read the tags the run actually wrote.
fn parse_ffmetadata(text: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for line in text.lines() {
        if line.starts_with(';') || line.starts_with('[') || line.trim().is_empty() {
            continue;
        }
        if let Some((key, value)) = line.split_once('=') {
            map.insert(key.to_string(), value.to_string());
        }
    }
    map
}

/// The metadata stage honors the configured `MusicBrainz` endpoint and writes a
/// complete `FFmetadata` document from it, without any real network.
///
/// The recording MBID override skips the `AcoustID` fingerprint path, so no input
/// media and no ffmpeg are needed: the run fetches the recording and its first
/// release from the injected endpoint and writes title, artist, recording id,
/// ISRC, and the release date. Both requests must land on the local server,
/// pinning that `musicbrainz_endpoint` really selects the fetch domain rather
/// than silently falling back to the hardcoded musicbrainz.org.
#[tokio::test]
async fn a_recording_mbid_fetches_metadata_through_the_configured_endpoint() {
    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let musicbrainz = wiremock::MockServer::start().await;
    mount_musicbrainz(&musicbrainz).await;

    let archive = wiremock::MockServer::start().await;
    mount_empty_cover_art_archive(&archive).await;

    let endpoint = format!("{}/ws/2", musicbrainz.uri());
    let options = hermetic_options(workspace.path(), &endpoint, &archive.uri());
    let output_path = options.output_path.clone();

    run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
        .await
        .expect("metadata fetch through the mock endpoint");

    let text = std::fs::read_to_string(&output_path).expect("ffmetadata output written");
    let tags = parse_ffmetadata(&text);
    assert_eq!(tags.get("title").map(String::as_str), Some("Test Recording"));
    assert_eq!(tags.get("ARTIST").map(String::as_str), Some("Test Artist"));
    assert_eq!(tags.get("MUSICBRAINZ_RECORDINGID").map(String::as_str), Some(RECORDING_MBID));
    assert_eq!(tags.get("ISRC").map(String::as_str), Some("USUM71300001"));
    assert_eq!(tags.get("ORIGINALDATE").map(String::as_str), Some("1987-07-27"));
    assert_eq!(tags.get("ALBUM").map(String::as_str), Some("Test Album"));
    assert_eq!(tags.get("DATE").map(String::as_str), Some("1987-07-27"));
    assert_eq!(tags.get("MUSICBRAINZ_ALBUMID").map(String::as_str), Some(RELEASE_MBID));
    assert_eq!(tags.get("TRACKNUMBER").map(String::as_str), Some("1"));

    let paths = musicbrainz
        .received_requests()
        .await
        .expect("request recorder is enabled")
        .iter()
        .map(|request| request.url.path().to_string())
        .collect::<Vec<_>>();
    assert!(paths.contains(&format!("/ws/2/recording/{RECORDING_MBID}")));
    assert!(paths.contains(&format!("/ws/2/release/{RELEASE_MBID}")));
}

/// A `MusicBrainz` server error fails the step loudly and names the endpoint,
/// instead of shipping a silently empty result.
///
/// The ws/2 paths answer a `503` storm, so the mediapm-owned per-entity retry
/// exhausts [`MUSICBRAINZ_FETCH_ATTEMPTS`] on the first entity fetch (the
/// recording) and then surfaces the failure. The step returns an error rather
/// than quietly writing fallback metadata, and that error names the configured
/// endpoint. Because the
/// recording never succeeds, the release entity is never fetched. The server
/// uses a short `Retry-After` so the retry cycle stays fast; the
/// production-shaped guard that cuts a server-supplied hour-long `Retry-After`
/// at the outer fetch deadline is pinned at the unit level, where that deadline
/// is injectable.
///
/// The bound below is loose because this test pays for the pacing it shares with
/// its siblings in this binary: six attempts of a retried `503`, each waiting
/// out a `Retry-After` and a one-second request slot. It still fails a step that
/// honors a server-controlled stall instead of surfacing the failure.
#[tokio::test]
async fn a_musicbrainz_server_error_fails_the_step_and_names_the_endpoint() {
    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let musicbrainz = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path_regex("^/ws/2/"))
        .respond_with(wiremock::ResponseTemplate::new(503).insert_header("Retry-After", "1"))
        .mount(&musicbrainz)
        .await;

    let endpoint = format!("{}/ws/2", musicbrainz.uri());
    let options = hermetic_options(workspace.path(), &endpoint, UNREACHABLE_CAA_ENDPOINT);

    let started = Instant::now();
    let result =
        run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
            .await;
    let elapsed = started.elapsed();

    let error = result.expect_err("a MusicBrainz error must fail the step");
    let rendered = format!("{error:#}");
    assert!(
        rendered.contains("MusicBrainz"),
        "the error should describe the MusicBrainz fetch failure, got: {rendered}"
    );
    let musicbrainz_address = musicbrainz.address().to_string();
    assert!(
        rendered.contains(musicbrainz_address.as_str()),
        "the error must name the failing MusicBrainz endpoint, got: {rendered}"
    );
    let received = musicbrainz.received_requests().await.expect("request recorder is enabled");
    assert_eq!(
        received.len(),
        MUSICBRAINZ_FETCH_ATTEMPTS as usize,
        "the recording entity must be retried to exhaustion before the step fails, so the release is never fetched",
    );
    assert!(
        elapsed < Duration::from_mins(1),
        "the bounded client must surface the failure rather than honor a server-controlled stall: {elapsed:?}"
    );
}

/// A dropped connection is retried instead of failing the step.
///
/// The proxy and the upstream both drop connections under load, and the failure
/// arrives as a `502` *response*. The mediapm-owned per-entity retry treats
/// retryable HTTP statuses, including `502`, as transient, so one `502`
/// followed by a good response must therefore succeed.
///
/// The expiring `502` mock carries priority 1, above the default 5, because
/// wiremock scans its mocks in mounting order and breaks a priority tie by
/// insertion: the recording mock mounted first would otherwise answer every
/// request and the `502` would never be served. Once the mock has matched its
/// one request it stops matching, so the retry of the same recording entity
/// reaches the recording mock and the release is then fetched once.
#[tokio::test]
async fn a_musicbrainz_502_is_retried() {
    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let musicbrainz = wiremock::MockServer::start().await;
    mount_musicbrainz(&musicbrainz).await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path_regex("^/ws/2/"))
        .respond_with(wiremock::ResponseTemplate::new(502))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&musicbrainz)
        .await;

    let archive = wiremock::MockServer::start().await;
    mount_empty_cover_art_archive(&archive).await;

    let endpoint = format!("{}/ws/2", musicbrainz.uri());
    let options = hermetic_options(workspace.path(), &endpoint, &archive.uri());

    let result =
        run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
            .await;

    assert!(result.is_ok(), "one dropped connection must not fail the step: {result:?}");
    let received = musicbrainz.received_requests().await.expect("request recorder is enabled");
    assert_eq!(
        received.len(),
        3,
        "the 502 attempt plus the recording retry and its release fetch: two would mean the 502 mock never matched",
    );
}

/// A persistent `502` still fails, and is attempted the declared number of
/// times.
///
/// Retrying is bounded per entity: the mediapm-owned retry makes
/// [`MUSICBRAINZ_FETCH_ATTEMPTS`] attempts for the failing recording entity and
/// then surfaces the failure instead of looping, so the release is never
/// fetched. One request per attempt is the other half of the contract. The
/// server sends a short `Retry-After` so the bounded storm stays fast and
/// deterministic.
#[tokio::test]
async fn a_persistent_musicbrainz_502_is_surfaced() {
    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let musicbrainz = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path_regex("^/ws/2/"))
        .respond_with(wiremock::ResponseTemplate::new(502).insert_header("Retry-After", "1"))
        .mount(&musicbrainz)
        .await;

    let endpoint = format!("{}/ws/2", musicbrainz.uri());
    let options = hermetic_options(workspace.path(), &endpoint, UNREACHABLE_CAA_ENDPOINT);

    let error =
        run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
            .await
            .expect_err("a persistent 502 must fail the step");

    let rendered = format!("{error:#}");
    assert!(rendered.contains("MusicBrainz"), "the error should name the fetch: {rendered}");
    let received = musicbrainz.received_requests().await.expect("request recorder is enabled");
    assert_eq!(
        received.len(),
        MUSICBRAINZ_FETCH_ATTEMPTS as usize,
        "each attempt makes one request, so the count is the bound",
    );
}

/// Cover art is discovered through the configured archive endpoint and its
/// bytes land in the slot artifact the downstream apply stage reads.
///
/// The run enables images, so after the `MusicBrainz` fetch it queries the
/// injected archive endpoint for the release's cover-art index, selects the
/// front image, downloads its bytes, and writes them to the first cover-art
/// slot. Both the archive index request and the image download must reach the
/// local archive server, and the slot file must hold exactly the served bytes.
#[tokio::test]
async fn cover_art_is_discovered_and_downloaded_through_the_configured_archive_endpoint() {
    let image_bytes = b"fake-jpeg-bytes";
    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let musicbrainz = wiremock::MockServer::start().await;
    mount_musicbrainz(&musicbrainz).await;
    let archive = wiremock::MockServer::start().await;

    let image_url = format!("{}/img/front.jpg", archive.uri());
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path(format!("/release/{RELEASE_MBID}")))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "images": [{
                "image": image_url,
                "thumbnails": {"250": format!("{image_url}?thumb"), "1200": format!("{image_url}?large")},
                "types": ["Front"],
                "comment": "",
                "approved": true
            }]
        })))
        .mount(&archive)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/img/front.jpg"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_raw(image_bytes, "image/jpeg"))
        .mount(&archive)
        .await;

    let musicbrainz_endpoint = format!("{}/ws/2", musicbrainz.uri());
    let mut options = hermetic_options(workspace.path(), &musicbrainz_endpoint, &archive.uri());
    options.write_images = mediapm::builtins::media_tagger::images::WriteImages::default();
    options.save_images_to_tags = true;
    options.embed_only_one_front_image = false;
    options.ca_providers = "caa_release".to_string();
    options.caa_image_size = "full".to_string();
    let output_path = options.output_path.clone();

    run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
        .await
        .expect("cover-art run through the mock archive");

    let text = std::fs::read_to_string(&output_path).expect("ffmetadata output written");
    let tags = parse_ffmetadata(&text);
    assert_eq!(
        tags.get("COVERART_URL").map(String::as_str),
        Some(image_url.as_str()),
        "the front image url must be written into the cover-art tag"
    );
    assert_eq!(tags.get("COVERART_MAINTYPE").map(String::as_str), Some("front"));

    let slot = workspace.path().join("coverart").join("coverart-slot-1.bin");
    let slot_bytes = std::fs::read(&slot).expect("first cover-art slot artifact written");
    assert_eq!(slot_bytes, image_bytes, "the slot must hold the exact downloaded image bytes");

    let paths = archive
        .received_requests()
        .await
        .expect("request recorder is enabled")
        .iter()
        .map(|request| request.url.path().to_string())
        .collect::<Vec<_>>();
    assert!(paths.contains(&format!("/release/{RELEASE_MBID}")));
    assert!(paths.contains(&"/img/front.jpg".to_string()));
}

/// A non-retryable `MusicBrainz` 4xx fails fast without exhausting attempts.
///
/// The recording endpoint answers `404`, which the mediapm-owned retry policy
/// treats as non-retryable. The step must fail on that first attempt rather than
/// spending the full [`MUSICBRAINZ_FETCH_ATTEMPTS`] budget, so the release entity
/// is never fetched and the failure surfaces quickly.
#[tokio::test]
async fn a_musicbrainz_4xx_fails_fast_without_exhausting_attempts() {
    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let musicbrainz = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path_regex("^/ws/2/"))
        .respond_with(wiremock::ResponseTemplate::new(404))
        .mount(&musicbrainz)
        .await;

    let endpoint = format!("{}/ws/2", musicbrainz.uri());
    let options = hermetic_options(workspace.path(), &endpoint, UNREACHABLE_CAA_ENDPOINT);

    let started = Instant::now();
    let error =
        run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
            .await
            .expect_err("a non-retryable 4xx must fail the step");
    let elapsed = started.elapsed();

    let rendered = format!("{error:#}");
    assert!(
        rendered.contains("MusicBrainz"),
        "the error should describe the MusicBrainz fetch failure, got: {rendered}"
    );
    let musicbrainz_address = musicbrainz.address().to_string();
    assert!(
        rendered.contains(musicbrainz_address.as_str()),
        "the error must name the failing MusicBrainz endpoint, got: {rendered}"
    );
    let received = musicbrainz.received_requests().await.expect("request recorder is enabled");
    assert_eq!(
        received.len(),
        1,
        "a non-retryable 4xx must fail on the first attempt without exhausting retries or fetching the release",
    );
    assert!(
        elapsed < Duration::from_secs(10),
        "a fast 4xx must not spend retry or pacing budget: {elapsed:?}"
    );
}

/// A cover-art archive error is a loud hard failure, not a silent skip.
///
/// With images enabled, the archive index endpoint answers `500`. The run must
/// fail rather than quietly continue without cover art, and the error must name
/// the archive endpoint that failed. This pins the no-silent-skip policy at the
/// integration level: a failed image fetch is a missing asset and stops the
/// step, it is not downgraded to a warning or an empty result.
#[tokio::test]
async fn a_cover_art_archive_error_fails_the_step_and_names_the_endpoint() {
    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let musicbrainz = wiremock::MockServer::start().await;
    mount_musicbrainz(&musicbrainz).await;
    let archive = wiremock::MockServer::start().await;

    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path(format!("/release/{RELEASE_MBID}")))
        .respond_with(wiremock::ResponseTemplate::new(500))
        .mount(&archive)
        .await;

    let musicbrainz_endpoint = format!("{}/ws/2", musicbrainz.uri());
    let mut options = hermetic_options(workspace.path(), &musicbrainz_endpoint, &archive.uri());
    options.write_images = mediapm::builtins::media_tagger::images::WriteImages::default();
    options.save_images_to_tags = true;
    options.embed_only_one_front_image = false;
    options.ca_providers = "caa_release".to_string();

    let result =
        run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
            .await;

    let error = result.expect_err("a cover-art archive error must fail the step");
    let rendered = format!("{error:#}");
    assert!(
        rendered.contains("cover-art") || rendered.contains("HTTP 500"),
        "the error should describe the cover-art failure, got: {rendered}"
    );
    let archive_address = archive.address().to_string();
    assert!(
        rendered.contains(archive_address.as_str()),
        "the error must name the failing archive endpoint, got: {rendered}"
    );
}

/// Creates a minimal media file carrying the given global metadata tags.
///
/// The file is an audio-only Matroska container copied from the demo fixture so
/// ffmpeg can extract the tags back out without a network dependency.
fn create_tagged_media(path: &Path, tags: &[(&str, &str)]) {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/media/demo.mkv");
    let env = fixture_generator::host_env_pairs();
    let mut command = fixture_generator::ffmpeg_command(&env);
    command
        .arg("-v")
        .arg("error")
        .arg("-y")
        .arg("-i")
        .arg(&fixture)
        .arg("-vn")
        .arg("-c:a")
        .arg("copy");
    for (key, value) in tags {
        command.arg("-metadata").arg(format!("{key}={value}"));
    }
    command.arg(path);
    let status = command.status().expect("ffmpeg available for tagged fixture");
    assert!(status.success(), "ffmpeg failed to create tagged media fixture");
}

/// With tag saving disabled, preserved existing global tags survive as the
/// fallback output.
#[tokio::test]
async fn disabling_tag_saving_preserves_existing_global_tags_when_requested() {
    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let input = workspace.path().join("input.mka");
    create_tagged_media(&input, &[("album", "Existing Album"), ("artist", "Existing Artist")]);
    let output = workspace.path().join("out.ffmetadata");
    let options = InternalMediaTaggerOptions {
        input_path: Some(input),
        output_path: output.clone(),
        acoustid_endpoint: DEFAULT_ACOUSTID_ENDPOINT.to_string(),
        musicbrainz_endpoint: format!("{}/ws/2", "http://127.0.0.1:9"),
        caa_endpoint: UNREACHABLE_CAA_ENDPOINT.to_string(),
        cache_dir: Some(workspace.path().join("cache")),
        cache_index_schema_file: None,
        cache_expiry_seconds: DEFAULT_CACHE_EXPIRY_SECONDS,
        use_cache: true,
        write_tags: mediapm::builtins::media_tagger::tags::WriteTags::default(),
        write_images: mediapm::builtins::media_tagger::images::WriteImages::default(),
        save_images_to_tags: DEFAULT_SAVE_IMAGES_TO_TAGS,
        embed_only_one_front_image: DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
        cover_art_slot_count: DEFAULT_COVER_ART_SLOT_COUNT,
        ca_providers: DEFAULT_CA_PROVIDERS.to_string(),
        caa_image_size: DEFAULT_CAA_IMAGE_SIZE.to_string(),
        caa_approved_only: DEFAULT_CAA_APPROVED_ONLY,
        preserve_existing_images: DEFAULT_PRESERVE_EXISTING_IMAGES,
        delete_tags: mediapm::builtins::media_tag_edit::DeleteTags::default(),
        delete_stream_tags: mediapm::builtins::media_tag_edit::DeleteStreamTags::default(),
        enable_tag_saving: false,
        enable_ratings: DEFAULT_ENABLE_RATINGS,
        release_ars: DEFAULT_RELEASE_ARS,
        track_ars: DEFAULT_TRACK_ARS,
        use_genres: false,
        only_my_genres: false,
        artists_genres: DEFAULT_ARTISTS_GENRES,
        folksonomy_tags: DEFAULT_FOLKSONOMY_TAGS,
        standalone_artist_genres: DEFAULT_STANDALONE_ARTIST_GENRES,
        max_genres: 5,
        min_genre_usage: 90,
        genres_filter: "-seen live\n-favorites\n-fixme\n-owned".to_string(),
        join_genres: String::new(),
        identifiers: mediapm::config::MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                mediapm::config::IdentifierIntent::None,
            ),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(
                mediapm::config::IdentifierIntent::None,
            ),
            musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(
                mediapm::config::IdentifierIntent::None,
            ),
            musicbrainz_track_id: mediapm_utils::Value::Raw::Stated(
                mediapm::config::IdentifierIntent::None,
            ),
            isrc: mediapm_utils::Value::Raw::Stated(mediapm::config::IdentifierIntent::None),
            discid: mediapm_utils::Value::Raw::Stated(mediapm::config::IdentifierIntent::None),
            iswc: mediapm_utils::Value::Raw::Stated(mediapm::config::IdentifierIntent::None),
        },
        enable_logged_in_features_musicbrainz: DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ,
        enable_logged_in_features_acoustid: DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID,
        metadata_selection: MetadataSelection {
            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
        },

        auth_file: None,
    };

    run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
        .await
        .expect("disabled tag saving with fallback");

    let tags = parse_ffmetadata(&std::fs::read_to_string(&output).expect("ffmetadata written"));
    assert_eq!(tags.get("ALBUM").map(String::as_str), Some("Existing Album"));
    assert_eq!(tags.get("ARTIST").map(String::as_str), Some("Existing Artist"));
}

/// With tag saving disabled and preservation off, existing global tags are
/// dropped from the fallback output.
#[tokio::test]
async fn disabling_tag_saving_drops_existing_global_tags_when_not_preserved() {
    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let input = workspace.path().join("input.mka");
    create_tagged_media(&input, &[("album", "Existing Album")]);
    let output = workspace.path().join("out.ffmetadata");
    let options = InternalMediaTaggerOptions {
        input_path: Some(input),
        output_path: output.clone(),
        acoustid_endpoint: DEFAULT_ACOUSTID_ENDPOINT.to_string(),
        musicbrainz_endpoint: format!("{}/ws/2", "http://127.0.0.1:9"),
        caa_endpoint: UNREACHABLE_CAA_ENDPOINT.to_string(),
        cache_dir: Some(workspace.path().join("cache")),
        cache_index_schema_file: None,
        cache_expiry_seconds: DEFAULT_CACHE_EXPIRY_SECONDS,
        use_cache: true,
        write_tags: mediapm::builtins::media_tagger::tags::WriteTags::default(),
        write_images: mediapm::builtins::media_tagger::images::WriteImages::default(),
        save_images_to_tags: DEFAULT_SAVE_IMAGES_TO_TAGS,
        embed_only_one_front_image: DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
        cover_art_slot_count: DEFAULT_COVER_ART_SLOT_COUNT,
        ca_providers: DEFAULT_CA_PROVIDERS.to_string(),
        caa_image_size: DEFAULT_CAA_IMAGE_SIZE.to_string(),
        caa_approved_only: DEFAULT_CAA_APPROVED_ONLY,
        preserve_existing_images: DEFAULT_PRESERVE_EXISTING_IMAGES,
        delete_tags: mediapm::builtins::media_tag_edit::DeleteTags {
            all: true,
            names: std::collections::BTreeSet::default(),
        },
        delete_stream_tags: mediapm::builtins::media_tag_edit::DeleteStreamTags::default(),
        enable_tag_saving: false,
        enable_ratings: DEFAULT_ENABLE_RATINGS,
        release_ars: DEFAULT_RELEASE_ARS,
        track_ars: DEFAULT_TRACK_ARS,
        use_genres: false,
        only_my_genres: false,
        artists_genres: DEFAULT_ARTISTS_GENRES,
        folksonomy_tags: DEFAULT_FOLKSONOMY_TAGS,
        standalone_artist_genres: DEFAULT_STANDALONE_ARTIST_GENRES,
        max_genres: 5,
        min_genre_usage: 90,
        genres_filter: "-seen live\n-favorites\n-fixme\n-owned".to_string(),
        join_genres: String::new(),
        identifiers: mediapm::config::MediaIdentifiers {
            musicbrainz_recording_id: mediapm_utils::Value::Raw::Stated(
                mediapm::config::IdentifierIntent::None,
            ),
            musicbrainz_release_id: mediapm_utils::Value::Raw::Stated(
                mediapm::config::IdentifierIntent::None,
            ),
            musicbrainz_release_group_id: mediapm_utils::Value::Raw::Stated(
                mediapm::config::IdentifierIntent::None,
            ),
            musicbrainz_track_id: mediapm_utils::Value::Raw::Stated(
                mediapm::config::IdentifierIntent::None,
            ),
            isrc: mediapm_utils::Value::Raw::Stated(mediapm::config::IdentifierIntent::None),
            discid: mediapm_utils::Value::Raw::Stated(mediapm::config::IdentifierIntent::None),
            iswc: mediapm_utils::Value::Raw::Stated(mediapm::config::IdentifierIntent::None),
        },
        enable_logged_in_features_musicbrainz: DEFAULT_ENABLE_LOGGED_IN_FEATURES_MUSICBRAINZ,
        enable_logged_in_features_acoustid: DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID,
        metadata_selection: MetadataSelection {
            include_user_genres: false,
            include_user_ratings: false,
            include_user_collections: false,
            include_user_tags: false,
        },

        auth_file: None,
    };

    run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
        .await
        .expect("disabled tag saving without fallback");

    let tags = parse_ffmetadata(&std::fs::read_to_string(&output).expect("ffmetadata written"));
    assert!(
        !tags.contains_key("album") && !tags.contains_key("ALBUM"),
        "existing global tags must be dropped when preservation is off: {tags:?}"
    );
}

/// When tagging succeeds, preserved existing global tags survive and the
/// tagger's values win on collision.
#[tokio::test]
async fn a_successful_tag_run_merges_existing_global_tags_with_tagger_values_winning() {
    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let input = workspace.path().join("input.mka");
    create_tagged_media(&input, &[("artist", "Existing Artist"), ("comment", "Keep Me")]);
    let musicbrainz = wiremock::MockServer::start().await;
    mount_musicbrainz(&musicbrainz).await;

    let archive = wiremock::MockServer::start().await;
    mount_empty_cover_art_archive(&archive).await;

    let endpoint = format!("{}/ws/2", musicbrainz.uri());
    let mut options = hermetic_options(workspace.path(), &endpoint, &archive.uri());
    options.input_path = Some(input);
    options.delete_tags = mediapm::builtins::media_tag_edit::DeleteTags::default();
    let output_path = options.output_path.clone();

    run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
        .await
        .expect("tagged merge run");

    let tags =
        parse_ffmetadata(&std::fs::read_to_string(&output_path).expect("ffmetadata written"));
    assert_eq!(
        tags.get("ARTIST").map(String::as_str),
        Some("Test Artist"),
        "tagger values win on collision with existing global tags"
    );
    assert_eq!(
        tags.get("COMMENT").map(String::as_str),
        Some("Keep Me"),
        "non-colliding existing global tags survive merge"
    );
    assert_eq!(tags.get("title").map(String::as_str), Some("Test Recording"));
}

/// When tagging succeeds with preservation off, existing global tags are not
/// carried into the output even when they do not collide.
#[tokio::test]
async fn a_successful_tag_run_drops_existing_global_tags_when_not_preserved() {
    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let input = workspace.path().join("input.mka");
    create_tagged_media(&input, &[("artist", "Existing Artist"), ("comment", "Drop Me")]);
    let musicbrainz = wiremock::MockServer::start().await;
    mount_musicbrainz(&musicbrainz).await;

    let archive = wiremock::MockServer::start().await;
    mount_empty_cover_art_archive(&archive).await;

    let endpoint = format!("{}/ws/2", musicbrainz.uri());
    let mut options = hermetic_options(workspace.path(), &endpoint, &archive.uri());
    options.input_path = Some(input);
    options.delete_tags = mediapm::builtins::media_tag_edit::DeleteTags {
        all: true,
        names: std::collections::BTreeSet::default(),
    };
    let output_path = options.output_path.clone();

    run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
        .await
        .expect("tagged run without preservation");

    let tags =
        parse_ffmetadata(&std::fs::read_to_string(&output_path).expect("ffmetadata written"));
    assert_eq!(
        tags.get("ARTIST").map(String::as_str),
        Some("Test Artist"),
        "tagger values still define the output"
    );
    assert!(
        !tags.contains_key("COMMENT") && !tags.contains_key("comment"),
        "existing global tags must be dropped when preservation is off: {tags:?}"
    );
}

#[tokio::test]
async fn wanted_user_data_dropped_when_musicbrainz_login_features_disabled() {
    let logs = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer({
            let logs = std::sync::Arc::clone(&logs);
            move || CapturingLogWriter(std::sync::Arc::clone(&logs))
        })
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let musicbrainz = wiremock::MockServer::start().await;
    mount_musicbrainz(&musicbrainz).await;

    let archive = wiremock::MockServer::start().await;
    mount_empty_cover_art_archive(&archive).await;

    let endpoint = format!("{}/ws/2", musicbrainz.uri());
    let mut options = hermetic_options(workspace.path(), &endpoint, &archive.uri());
    options.enable_logged_in_features_musicbrainz = false;
    options.metadata_selection = MetadataSelection::default();
    let output_path = options.output_path.clone();

    run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
        .await
        .expect("run should succeed when wanted user-data is dropped by flag");

    assert!(output_path.exists(), "output ffmetadata should be written");

    let requests = musicbrainz.received_requests().await.expect("requests");
    assert!(!requests.is_empty(), "musicbrainz should be queried");
    for req in requests {
        let url = req.url.to_string();
        assert!(
            !url.contains("user-genres")
                && !url.contains("user-ratings")
                && !url.contains("user-tags")
                && !url.contains("user-collections"),
            "dropped user-data must not be requested: {url}"
        );
        assert!(
            req.headers.get("authorization").is_none(),
            "dropped user-data must not send authorization"
        );
    }

    let captured = String::from_utf8(logs.lock().expect("log buffer").clone())
        .expect("captured logs are UTF-8");
    for field in ["user-genres", "user-ratings", "user-collections", "user-tags"] {
        let expected =
            format!("dropped {field} because logged-in features for MusicBrainz are disabled");
        assert!(
            captured.contains(&expected),
            "the dropped field must be named in the info log: {expected}\nlogs: {captured}"
        );
    }
}

#[tokio::test]
async fn deselected_user_data_is_silent_without_login() {
    const POSITIVE_CONTROL: &str = "deselected-silence positive control: log capture is live";

    let logs = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer({
            let logs = std::sync::Arc::clone(&logs);
            move || CapturingLogWriter(std::sync::Arc::clone(&logs))
        })
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    tracing::info!("{}", POSITIVE_CONTROL);

    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let musicbrainz = wiremock::MockServer::start().await;
    mount_musicbrainz(&musicbrainz).await;
    let archive = wiremock::MockServer::start().await;
    mount_empty_cover_art_archive(&archive).await;

    let endpoint = format!("{}/ws/2", musicbrainz.uri());
    let mut options = hermetic_options(workspace.path(), &endpoint, &archive.uri());
    options.enable_logged_in_features_musicbrainz = true;
    options.auth_file = None;
    options.metadata_selection = MetadataSelection {
        include_user_genres: false,
        include_user_ratings: false,
        include_user_collections: false,
        include_user_tags: false,
    };

    run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
        .await
        .expect("deselected user data needs no login");

    let captured = String::from_utf8(logs.lock().expect("log buffer").clone())
        .expect("captured logs are UTF-8");
    assert!(
        captured.contains(POSITIVE_CONTROL),
        "positive control must be captured before checking silence: {captured}"
    );
    assert!(
        !captured.contains("dropped ") && !captured.contains("logged-in features"),
        "a caller-deselected field must not produce a dropped notice: {captured}"
    );

    let requests = musicbrainz.received_requests().await.expect("requests");
    assert!(!requests.is_empty(), "musicbrainz should be queried");
    for request in requests {
        let url = request.url.to_string();
        assert!(
            !url.contains("user-genres")
                && !url.contains("user-ratings")
                && !url.contains("user-tags")
                && !url.contains("user-collections"),
            "deselected user data must not be requested: {url}"
        );
        assert!(
            request.headers.get("authorization").is_none(),
            "deselected user data must not send authorization"
        );
    }
}

#[tokio::test]
async fn wanted_user_data_errors_when_musicbrainz_login_unavailable() {
    let workspace = mediapm_utils::temp::output_dir().expect("workspace");
    let musicbrainz = wiremock::MockServer::start().await;
    mount_musicbrainz(&musicbrainz).await;

    let endpoint = format!("{}/ws/2", musicbrainz.uri());
    let mut options = hermetic_options(workspace.path(), &endpoint, UNREACHABLE_CAA_ENDPOINT);
    options.enable_logged_in_features_musicbrainz = true;
    options.metadata_selection = MetadataSelection::default();
    options.auth_file = None;

    let err =
        run_internal_media_tagger(options, &mediapm::child_env::default_host_inherited_env_pairs())
            .await
            .expect_err("wanted user-data with no login should fail");
    let message = format!("{err:#}");
    assert!(
        message.contains("no MusicBrainz login is available")
            || message.contains("MusicBrainz OAuth client credentials are missing"),
        "error should explain missing login or missing client credentials: {message}"
    );
}

/// The `AcoustID` key reaches the tagger only through the unified auth file.
///
/// A hostile ambient `ACOUSTID_API_KEY` is installed while both runs execute:
/// a stored key must open the fingerprint path, and removing the auth file
/// must close it. The stub input makes an opened gate observable at decode,
/// before any network lookup, so the test stays hermetic.
#[tokio::test]
async fn acoustid_key_comes_only_from_the_auth_file() {
    const HOSTILE_ENV_NAME: &str = "ACOUSTID_API_KEY";
    const POSITIVE_CONTROL: &str = "acoustid-key-source positive control: log capture is live";

    /// Restores the ambient key name after the runs, even on panic.
    struct RestoreEnv(Option<std::ffi::OsString>);
    impl Drop for RestoreEnv {
        fn drop(&mut self) {
            let _env = mediapm::example_isolation::lock_process_env();
            // SAFETY: this guard still owns the process env lock, so no
            // reader can observe a half-restored credential name.
            unsafe {
                match self.0.take() {
                    Some(value) => std::env::set_var("ACOUSTID_API_KEY", value),
                    None => std::env::remove_var("ACOUSTID_API_KEY"),
                }
            }
        }
    }

    let previous = {
        let _env = mediapm::example_isolation::lock_process_env();
        let previous = std::env::var_os(HOSTILE_ENV_NAME);
        // SAFETY: the process env lock is held for the whole mutation.
        unsafe { std::env::set_var(HOSTILE_ENV_NAME, "ambient-key-must-be-ignored") };
        previous
    };
    let _restore = RestoreEnv(previous);

    let logs = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer({
            let logs = std::sync::Arc::clone(&logs);
            move || CapturingLogWriter(std::sync::Arc::clone(&logs))
        })
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    tracing::info!("{POSITIVE_CONTROL}");

    let workspace = mediapm_utils::temp::output_dir().expect("temp dir");
    let input = workspace.path().join("input.mp3");
    std::fs::write(&input, b"dummy-bytes").expect("write input media stub");
    let auth_file = workspace.path().join("auth.json");
    save_auth_file(
        &auth_file,
        &AuthFile {
            services: AuthServices {
                acoustid: Some(AcoustIdCredential {
                    api_key: "stored-key".to_string(),
                    user_api_key: "stored-user-key".to_string(),
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        },
    )
    .expect("seed the auth file with an AcoustID key");

    let error = run_internal_media_tagger(
        autodetect_options(workspace.path(), Some(&auth_file), &input),
        &mediapm::child_env::default_host_inherited_env_pairs(),
    )
    .await
    .expect_err("autodetect with a stored key must reach decode");
    assert!(
        format!("{error:#}").contains("decoding media for fingerprinting"),
        "a key stored in the auth file must open the fingerprint path: {error:#}"
    );

    std::fs::remove_file(&auth_file).expect("remove the auth file");
    let error = run_internal_media_tagger(
        autodetect_options(workspace.path(), Some(&auth_file), &input),
        &mediapm::child_env::default_host_inherited_env_pairs(),
    )
    .await
    .expect_err("autodetect without a stored key must fail before decode");
    let message = format!("{error:#}");
    assert!(
        message.contains("mediapm auth login acoustid"),
        "the missing-key error must name the login command: {message}"
    );
    assert!(
        !message.contains("decoding media for fingerprinting"),
        "an ambient key must not satisfy the gate: {message}"
    );

    let captured = String::from_utf8(logs.lock().expect("log buffer").clone())
        .expect("captured logs are UTF-8");
    assert!(
        captured.contains(POSITIVE_CONTROL),
        "positive control must be captured before checking key-source logs: {captured}"
    );
}

/// A malformed or unknown-version auth file is logged instead of being
/// silently downgraded to a logged-out gate.
#[tokio::test]
async fn an_unreadable_auth_file_is_reported_at_the_acoustid_gate() {
    const POSITIVE_CONTROL: &str = "auth-file-error positive control: log capture is live";

    let logs = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer({
            let logs = std::sync::Arc::clone(&logs);
            move || CapturingLogWriter(std::sync::Arc::clone(&logs))
        })
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    tracing::info!("{POSITIVE_CONTROL}");

    let workspace = mediapm_utils::temp::output_dir().expect("temp dir");
    let input = workspace.path().join("input.mp3");
    std::fs::write(&input, b"dummy-bytes").expect("write input media stub");
    let auth_file = workspace.path().join("auth.json");
    std::fs::write(&auth_file, r#"{"version":999,"services":{}}"#)
        .expect("seed an unknown-version auth file");

    let error = run_internal_media_tagger(
        autodetect_options(workspace.path(), Some(&auth_file), &input),
        &mediapm::child_env::default_host_inherited_env_pairs(),
    )
    .await
    .expect_err("an unreadable auth file must not unlock autodetection");
    let message = format!("{error:#}");
    assert!(
        message.contains("mediapm auth login acoustid"),
        "the missing-key error must name the login command: {message}"
    );

    let captured = String::from_utf8(logs.lock().expect("log buffer").clone())
        .expect("captured logs are UTF-8");
    assert!(
        captured.contains(POSITIVE_CONTROL),
        "positive control must be captured before checking auth-file logs: {captured}"
    );
    assert!(
        captured.contains("unsupported auth file version 999"),
        "the auth-file decode error must be reported, not silently logged out: {captured}"
    );
}

/// The payload tagger resolves credentials from the host-resolved auth-file path,
/// not from a sandbox-cwd default. This pins the production path: the top-level
/// `--auth-file` is resolved by main into `paths.auth_file` (consumed before the
/// `builtin` subcommand, so the subcommand arg is absent) and the runner must use
/// that resolved host path even when `MEDIAPM_AUTH_FILE` is not present in the
/// environment.
#[expect(
    clippy::too_many_lines,
    reason = "hermetic regression keeps auth, wiremock, args, and env setup in one readable scenario"
)]
#[tokio::test]
async fn regression_the_payload_tagger_uses_the_exported_credential_path() {
    struct RestoreEnv {
        name: &'static str,
        previous: Option<std::ffi::OsString>,
    }
    impl Drop for RestoreEnv {
        fn drop(&mut self) {
            // SAFETY: process-env lock is held for the test duration.
            unsafe {
                match &self.previous {
                    Some(value) => std::env::set_var(self.name, value),
                    None => std::env::remove_var(self.name),
                }
            }
        }
    }

    let archive = wiremock::MockServer::start().await;
    mount_empty_cover_art_archive(&archive).await;

    let host = mediapm_utils::temp::output_dir().expect("host workspace");
    let sandbox = mediapm_utils::temp::output_dir().expect("sandbox");

    // Host auth file holds a usable MusicBrainz token (outside the sandbox).
    let host_auth_file = host.path().join(".mediapm").join("auth.json");
    std::fs::create_dir_all(host_auth_file.parent().expect("parent")).expect("mkdir");
    save_auth_file(
        &host_auth_file,
        &AuthFile {
            services: AuthServices {
                musicbrainz: Some(mediapm::auth::store::MusicBrainzCredential {
                    client_id: "client-id".to_owned(),
                    client_secret: "client-secret".to_owned(),
                    session: Some(mediapm::auth::store::MusicBrainzSession {
                        token: mediapm::auth::store::MusicBrainzToken {
                            access_token: "host-token".to_owned(),
                            refresh_token: None,
                            expires_at_unix: u64::MAX,
                            scopes: Vec::new(),
                            token_type: "Bearer".to_owned(),
                        },
                    }),
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        },
    )
    .expect("save host auth");

    let musicbrainz = wiremock::MockServer::start().await;
    let mut recording = recording_json();
    recording["user-tags"] = serde_json::json!([{"name": "favorite", "count": 1}]);
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path(format!("/ws/2/recording/{RECORDING_MBID}")))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(recording))
        .mount(&musicbrainz)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path(format!("/ws/2/release/{RELEASE_MBID}")))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(release_json()))
        .mount(&musicbrainz)
        .await;

    let args = mediapm_cli::InternalMediaTaggerArgs {
        input: String::new(),
        output: "out.ffmeta".to_string(),
        sandbox: Some(sandbox.path().display().to_string()),
        acoustid_endpoint: DEFAULT_ACOUSTID_ENDPOINT.to_string(),
        musicbrainz_endpoint: format!("{}/ws/2", musicbrainz.uri()),
        caa_endpoint: archive.uri(),
        cache_dir: Some(sandbox.path().join("cache").display().to_string()),
        cache_index_schema_file: None,
        auth_file: None,
        cache_expiry_seconds: DEFAULT_CACHE_EXPIRY_SECONDS as u64,
        use_cache: true,
        write_tags: "all".to_string(),
        write_images: "all".to_string(),
        save_images_to_tags: DEFAULT_SAVE_IMAGES_TO_TAGS,
        embed_only_one_front_image: DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
        ca_providers: DEFAULT_CA_PROVIDERS.to_string(),
        caa_image_size: DEFAULT_CAA_IMAGE_SIZE.to_string(),
        caa_approved_only: DEFAULT_CAA_APPROVED_ONLY,
        preserve_existing_images: DEFAULT_PRESERVE_EXISTING_IMAGES,
        delete_tags: None,
        delete_stream_tags: None,
        enable_tag_saving: DEFAULT_ENABLE_TAG_SAVING,
        enable_ratings: DEFAULT_ENABLE_RATINGS,
        release_ars: DEFAULT_RELEASE_ARS,
        track_ars: DEFAULT_TRACK_ARS,
        use_genres: false,
        only_my_genres: false,
        artists_genres: DEFAULT_ARTISTS_GENRES,
        folksonomy_tags: DEFAULT_FOLKSONOMY_TAGS,
        standalone_artist_genres: DEFAULT_STANDALONE_ARTIST_GENRES,
        max_genres: 5,
        min_genre_usage: 90,
        genres_filter: "-seen live\n-favorites\n-fixme\n-owned".to_string(),
        join_genres: String::new(),
        enable_logged_in_features_musicbrainz: true,
        enable_logged_in_features_acoustid: DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID,
        include_user_genres: false,
        include_user_ratings: false,
        include_user_collections: false,
        include_user_tags: true,
        cover_art_slot_count: DEFAULT_COVER_ART_SLOT_COUNT,
        musicbrainz_recording_id: Some(RECORDING_MBID.to_string()),
        musicbrainz_release_id: None,
        musicbrainz_release_group_id: None,
        musicbrainz_track_id: None,
        isrc: None,
        discid: None,
        iswc: None,
    };

    // Production path: the top-level --auth-file is resolved by main into
    // paths.auth_file (host path). The subcommand arg is None and the env is
    // absent, so the runner must use the resolved host path.
    let mut paths = mediapm::MediaPmPaths::from_root(sandbox.path());
    paths.auth_file = host_auth_file.clone();
    let _env_lock = mediapm::example_isolation::lock_process_env();
    let _restore =
        RestoreEnv { name: "MEDIAPM_AUTH_FILE", previous: std::env::var_os("MEDIAPM_AUTH_FILE") };
    // SAFETY: process-env lock is held for the test duration.
    unsafe {
        std::env::remove_var("MEDIAPM_AUTH_FILE");
    }

    mediapm::builtins::cli::run_media_tagger_sandbox(&args, &paths)
        .await
        .expect("payload tagger should use the host-resolved auth-file path");

    let output = std::fs::read_to_string(sandbox.path().join("out.ffmeta")).expect("output");
    let metadata = parse_ffmetadata(&output);
    assert_eq!(metadata.get("title").map(String::as_str), Some("Test Recording"));

    // Proves logged-in features were actually used (the token was read).
    let requests = musicbrainz.received_requests().await.expect("requests");
    assert!(
        requests.iter().any(|request| request.headers.get("authorization").is_some()),
        "the host auth token must be used for logged-in MusicBrainz requests"
    );
}

/// The inherited `MEDIAPM_AUTH_FILE` env is also accepted (R48/R51 mirror): when
/// the subcommand arg is absent and the resolved host path is not the right one,
/// the runner falls back to the exported env var.
#[expect(
    clippy::too_many_lines,
    reason = "hermetic regression keeps auth, wiremock, args, and env setup in one readable scenario"
)]
#[tokio::test]
async fn regression_the_payload_tagger_uses_the_inherited_auth_file_env() {
    struct RestoreEnv {
        name: &'static str,
        previous: Option<std::ffi::OsString>,
    }
    impl Drop for RestoreEnv {
        fn drop(&mut self) {
            // SAFETY: process-env lock is held for the test duration.
            unsafe {
                match &self.previous {
                    Some(value) => std::env::set_var(self.name, value),
                    None => std::env::remove_var(self.name),
                }
            }
        }
    }

    let archive = wiremock::MockServer::start().await;
    mount_empty_cover_art_archive(&archive).await;

    let host = mediapm_utils::temp::output_dir().expect("host workspace");
    let sandbox = mediapm_utils::temp::output_dir().expect("sandbox");

    let host_auth_file = host.path().join(".mediapm").join("auth.json");
    std::fs::create_dir_all(host_auth_file.parent().expect("parent")).expect("mkdir");
    save_auth_file(
        &host_auth_file,
        &AuthFile {
            services: AuthServices {
                musicbrainz: Some(mediapm::auth::store::MusicBrainzCredential {
                    client_id: "client-id".to_owned(),
                    client_secret: "client-secret".to_owned(),
                    session: Some(mediapm::auth::store::MusicBrainzSession {
                        token: mediapm::auth::store::MusicBrainzToken {
                            access_token: "host-token".to_owned(),
                            refresh_token: None,
                            expires_at_unix: u64::MAX,
                            scopes: Vec::new(),
                            token_type: "Bearer".to_owned(),
                        },
                    }),
                }),
                ..AuthServices::default()
            },
            ..AuthFile::default()
        },
    )
    .expect("save host auth");

    let musicbrainz = wiremock::MockServer::start().await;
    let mut recording = recording_json();
    recording["user-tags"] = serde_json::json!([{"name": "favorite", "count": 1}]);
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path(format!("/ws/2/recording/{RECORDING_MBID}")))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(recording))
        .mount(&musicbrainz)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path(format!("/ws/2/release/{RELEASE_MBID}")))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(release_json()))
        .mount(&musicbrainz)
        .await;

    let args = mediapm_cli::InternalMediaTaggerArgs {
        input: String::new(),
        output: "out.ffmeta".to_string(),
        sandbox: Some(sandbox.path().display().to_string()),
        acoustid_endpoint: DEFAULT_ACOUSTID_ENDPOINT.to_string(),
        musicbrainz_endpoint: format!("{}/ws/2", musicbrainz.uri()),
        caa_endpoint: archive.uri(),
        cache_dir: Some(sandbox.path().join("cache").display().to_string()),
        cache_index_schema_file: None,
        auth_file: None,
        cache_expiry_seconds: DEFAULT_CACHE_EXPIRY_SECONDS as u64,
        use_cache: true,
        write_tags: "all".to_string(),
        write_images: "all".to_string(),
        save_images_to_tags: DEFAULT_SAVE_IMAGES_TO_TAGS,
        embed_only_one_front_image: DEFAULT_EMBED_ONLY_ONE_FRONT_IMAGE,
        ca_providers: DEFAULT_CA_PROVIDERS.to_string(),
        caa_image_size: DEFAULT_CAA_IMAGE_SIZE.to_string(),
        caa_approved_only: DEFAULT_CAA_APPROVED_ONLY,
        preserve_existing_images: DEFAULT_PRESERVE_EXISTING_IMAGES,
        delete_tags: None,
        delete_stream_tags: None,
        enable_tag_saving: DEFAULT_ENABLE_TAG_SAVING,
        enable_ratings: DEFAULT_ENABLE_RATINGS,
        release_ars: DEFAULT_RELEASE_ARS,
        track_ars: DEFAULT_TRACK_ARS,
        use_genres: false,
        only_my_genres: false,
        artists_genres: DEFAULT_ARTISTS_GENRES,
        folksonomy_tags: DEFAULT_FOLKSONOMY_TAGS,
        standalone_artist_genres: DEFAULT_STANDALONE_ARTIST_GENRES,
        max_genres: 5,
        min_genre_usage: 90,
        genres_filter: "-seen live\n-favorites\n-fixme\n-owned".to_string(),
        join_genres: String::new(),
        enable_logged_in_features_musicbrainz: true,
        enable_logged_in_features_acoustid: DEFAULT_ENABLE_LOGGED_IN_FEATURES_ACOUSTID,
        include_user_genres: false,
        include_user_ratings: false,
        include_user_collections: false,
        include_user_tags: true,
        cover_art_slot_count: DEFAULT_COVER_ART_SLOT_COUNT,
        musicbrainz_recording_id: Some(RECORDING_MBID.to_string()),
        musicbrainz_release_id: None,
        musicbrainz_release_group_id: None,
        musicbrainz_track_id: None,
        isrc: None,
        discid: None,
        iswc: None,
    };

    // Env is present (mirrors inherited env); the resolved host path is wrong.
    let mut paths = mediapm::MediaPmPaths::from_root(sandbox.path());
    paths.auth_file = sandbox.path().join(".mediapm").join("auth.json");
    let _env_lock = mediapm::example_isolation::lock_process_env();
    let _restore =
        RestoreEnv { name: "MEDIAPM_AUTH_FILE", previous: std::env::var_os("MEDIAPM_AUTH_FILE") };
    // SAFETY: process-env lock is held for the test duration.
    unsafe {
        std::env::set_var("MEDIAPM_AUTH_FILE", &host_auth_file);
    }

    mediapm::builtins::cli::run_media_tagger_sandbox(&args, &paths)
        .await
        .expect("payload tagger should use the inherited MEDIAPM_AUTH_FILE env");

    let requests = musicbrainz.received_requests().await.expect("requests");
    assert!(
        requests.iter().any(|request| request.headers.get("authorization").is_some()),
        "the host auth token must be used for logged-in MusicBrainz requests"
    );
}

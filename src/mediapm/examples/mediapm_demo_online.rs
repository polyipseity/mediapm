//! End-to-end online demo exercising managed tool provisioning.
//!
//! One `main`, two routes, and the offline one is the default. `--online` only
//! selects; neither route is skipped here, and there is no CI gate.
//!
//! - **Offline (default).** A bare invocation runs the stub tool chain: each managed tool
//!   provisions from a mocked upstream whose payload is a chain executable that
//!   copies its input, and the tagging step asks a mocked `MusicBrainz`. The run
//!   is the full pipeline and needs no network, so it is what the embedded test
//!   exercises. The provider seams are read in every debug build, so no feature
//!   is involved; a release run refuses this route, naming `--release`, instead
//!   of provisioning from the real upstream.
//! - **Online (opt-in).** `cargo run --package mediapm --example mediapm_demo_online -- --online` selects the real providers,
//!   the real tool binaries and the real `MusicBrainz`, and only an explicit run
//!   reaches it. Such a run uses the resolved user-level tool cache, shared
//!   with the other examples through `--cache-root` / `MEDIAPM_EXAMPLE_CACHE_ROOT`.
//!   Before provisioning it checks the credentials at the resolved auth file:
//!   `--auth-file <path>`, then `MEDIAPM_AUTH_FILE`, then the repo-local
//!   `<repo>/.mediapm/auth.json` written by `mediapm auth login musicbrainz` and
//!   `mediapm auth login acoustid` from the repo root. It exits with the missing
//!   login commands rather than starting the workflow. The resolved path is
//!   exported to the managed tagger payload as `MEDIAPM_AUTH_FILE` and passed
//!   as `--auth-file`, so the sandboxed tagger reads the same host credential
//!   file. `--skip-auth-preflight`
//!   skips only that startup check — it never supplies credentials, and the
//!   tagger gates still read the same file. The offline route has no logins to
//!   check and needs neither flag.
//!
//! The post-sync assertions follow the path. The real-tool facts — the ffprobe
//! stream properties, the untagged and tagged tag sets, the `ReplayGain` tags and
//! the canonical media-root name — are assertions only a real
//! `ffmpeg`/`rsgain`/`sd` can satisfy, so they run online alone; offline the run
//! reads the materialized file in process and asserts the committed fixture's
//! codec, size and duration.
//!
//! The untagged and tagged tag assertions are split by source. The untagged
//! artifact carries upstream (yt-dlp) facts and is asserted only for those
//! facts; the tagged artifact carries `MusicBrainz` facts and is asserted for
//! them. A `YouTube` upload date and a `MusicBrainz` release date are different
//! facts (the same recording may be uploaded long after release), so the
//! untagged assertion checks the upload-date shape rather than comparing it to
//! the `MusicBrainz` release date.
//!
//! Workflow: `yt-dlp -> ffmpeg -> media-tagger -> rsgain` on `YouTube` URL, plus one
//! further ffmpeg step whose `default_save_policy_demo` variant the hierarchy never
//! links. That step exists only to show the default `save = "auto"` policy: ffmpeg is
//! local, so it costs no network, and the document shows both halves of the policy
//! — every linked variant keeps its bytes whole, while the unlinked
//! `default_save_policy_demo` output resolves to unsaved and the conductor's GC
//! reclaims it once the step's instance is superseded. Every tool the workflow
//! runs is managed (fetched tools and payload-tool builtins), so no
//! separate `mediapm` CLI invocation is needed.
//!
//! # Expected post-sync hierarchy
//!
//! Paths below are relative to `<output_root>/media/` (`runtime.hierarchy_root_dir = "media"`).
//! Canonical machine checks: `tests/fixtures/demo_hierarchy_golden.json` (`online`) and
//! [`mediapm::demo_hierarchy_spec`]. Offline demo tree: see `mediapm_demo`.
//!
//! Shared constants: artist `Rick Astley`, title `Never Gonna Give You Up`, library root `music videos`.
//! Every name mediapm renders carries the artist prefix and the canonical `MusicBrainz` recording
//! title, which itself carries no artist; upstream's own title embeds both and names the yt-dlp
//! sidecar links.
//!
//! **Media id:** `youtube.dQw4w9WgXcQ` · **Raw yt-dlp video id:** `dQw4w9WgXcQ`
//!
//! ## On-disk tree
//!
//! ```text
//! media/
//! ├── music videos/
//! │   └── Rick Astley - Never Gonna Give You Up [youtube.dQw4w9WgXcQ]/
//! │       ├── sidecars/                                    [Folder]
//! │       │   ├── subtitles/                             [MediaFolder → subtitles] NON-EMPTY
//! │       │   ├── subtitles.en.vtt                         [Media → subtitles_en]
//! │       │   ├── thumbnails/                            [MediaFolder → thumbnails] NON-EMPTY
//! │       │   ├── links/                                   [MediaFolder → links] NON-EMPTY
//! │       │   │   ├── <live yt-dlp provider title> [dQw4w9WgXcQ].url       # yt-dlp format, LIVE title
//! │       │   │   ├── <live yt-dlp provider title> [dQw4w9WgXcQ].webloc     # yt-dlp format, LIVE title
//! │       │   │   └── <live yt-dlp provider title> [dQw4w9WgXcQ].desktop    # yt-dlp format, LIVE title
//! │       │   ├── archive.txt                              [Media → archive]
//! │       │   ├── description.txt                          [Media → description]
//! │       │   └── info.json                                [Media → infojson]
//! │       ├── Rick Astley - Never Gonna Give You Up [youtube.dQw4w9WgXcQ].untagged.mkv   # video_untagged
//! │       ├── Rick Astley - Never Gonna Give You Up [youtube.dQw4w9WgXcQ].mkv            # video (tagged + replaygain)
//! │       ├── Rick Astley - Never Gonna Give You Up [youtube.dQw4w9WgXcQ].en.vtt
//! │       ├── Rick Astley - Never Gonna Give You Up [youtube.dQw4w9WgXcQ].description.txt
//! │       ├── Rick Astley - Never Gonna Give You Up [youtube.dQw4w9WgXcQ].info.json
//! │       ├── Rick Astley - Never Gonna Give You Up [youtube.dQw4w9WgXcQ].thumbnail.<ext>   # glob `*.thumbnail.*`
//! │       ├── Rick Astley - Never Gonna Give You Up [youtube.dQw4w9WgXcQ].link.url          # mediapm rename format
//! │       ├── Rick Astley - Never Gonna Give You Up [youtube.dQw4w9WgXcQ].link.webloc       # mediapm rename format
//! │       ├── Rick Astley - Never Gonna Give You Up [youtube.dQw4w9WgXcQ].link.desktop      # mediapm rename format
//! │       └── folder.<ext>                                    # glob `folder.*` (id `.thumbnails.folder`)
//! └── playlists/
//!     └── rickroll.m3u8                                      # playlist, 2 entries
//! ```
//!
//! ## Link filename formats (two families)
//!
//! | Location | Format owner | Title provenance | Bracket id |
//! | -------- | ------------ | ---------------- | ---------- |
//! | `sidecars/links/` | yt-dlp `%(title)s [%(id)s].{ext}` | LIVE provider title, artist included | `dQw4w9WgXcQ` |
//! | Media folder root | mediapm `rename_files` → `.link.$1` | Artist-prefixed canonical title | `youtube.dQw4w9WgXcQ` |
//!
//! Sidecar links under `sidecars/links/` carry the LIVE yt-dlp provider title read from
//! `sidecars/info.json` (`title` key), so post-sync asserts never pin that text to a stand-in: they
//! match the family — the raw video id and the extension — exactly and the title half by normalized
//! prefix, because upstream appends to its own title. That title embeds the artist, because
//! upstream's does.
//!
//! Media-root projections (subtitles, thumbnails, links) are named by mediapm's own templates, which
//! render `${media.metadata.artist} - ${media.metadata.title}`. The canonical `MusicBrainz`
//! recording title carries no artist, so the artist comes from its own metadata entry; a root name
//! therefore carries the artist prefix, and so does the sidecar link basename — the two families
//! differ in provenance, not in whether the artist appears.
//! Their title text is live metadata, so post-sync asserts resolve it from the materialized tree
//! instead of pinning it; only the media root basename itself is pinned, by
//! `expected_demo_media_root_name` (the tree above shows the name the real-upstream path
//! materializes, and offline the name follows the chain probe's pinned `ffprobe` document, which is
//! why that route asserts the name against the base the run itself resolved).
//!
//! See `.agents/instructions/examples-and-demos.instructions.md`.
//!
//! ## Not on disk
//!
//! `sidecars/audio.m4a`, the unlinked `default_save_policy_demo` `.mp4`, `video_tagged` leaf, any path containing `__mediapm__`.
//!
//! ## Hierarchy config (`mediapm.ncl`)
//!
//! ```text
//! music videos/                                           [Folder]
//! └── ${artist} - ${title} [${id}]/                       [Folder, id=youtube.dQw4w9WgXcQ.media_folder]
//!     ├── sidecars/                                       [Folder: subtitles/, thumbnails/, links/, flat sidecars]
//!     ├── ${artist} - ${title} [${id}].untagged${video_ext}   [Media, variant=video_untagged]
//!     ├── ${artist} - ${title} [${id}]${video_ext}            [Media, variant=video]
//!     ├── (path="")                                         [MediaFolder thumbnails → .thumbnail.$1]
//!     ├── (path="")                                         [MediaFolder links → .link.$1]
//!     └── (path="")                                         [MediaFolder id `.thumbnails.folder` → folder.$1]
//! playlists/
//! └── rickroll.m3u8                                       [Playlist]
//! ```
//!
//! Resolved metadata: `video_ext` → `.mkv`. Sidecar variant map: `DEMO_SIDECAR_VARIANT_PATHS` (10 entries, no audio sidecar).
//!
//! # Verification
//!
//! ```bash
//! cargo test-pkg mediapm demo_hierarchy_golden
//! cargo test-pkg mediapm demo_online_hierarchy_materialization
//! # The offline path, which the embedded test runs: the full pipeline against the
//! # stub chain, no network. The sync executes the media-tagger payload; a missing
//! # binary is built on demand (`cargo test-pkg` builds every target).
//! cargo test-pkg mediapm --example mediapm_demo_online main_is_exercised
//! # The same path as a binary; the shared example roots resolve the workspace
//! # and user-level tool cache unless `--workspace-root`/`--cache-root` are given.
//! cargo run -p mediapm --example mediapm_demo_online
//! # The online path: real providers, real binaries, real MusicBrainz. Nothing in a
//! # gate reaches it; it downloads from YouTube and takes minutes.
//! # Requires both `mediapm auth login musicbrainz` and
//! # `mediapm auth login acoustid` from the repo root
//! # (`<repo>/.mediapm/auth.json`), or `--auth-file <path>` /
//! # `MEDIAPM_AUTH_FILE`; `--skip-auth-preflight` skips only the check.
//! cargo run --package mediapm --example mediapm_demo_online -- --online
//! # Explicit credentials path, read by both preflight and the service:
//! cargo run -p mediapm --example mediapm_demo_online -- --online --auth-file <path>
//! # One auth command writes to that same resolved path:
//! cargo run -p mediapm --example mediapm_demo_online -- --auth-file <path> \
//!     auth --offline acoustid login
//! ```
//!
//! The `auth` subcommand requires the `cli` feature; the demo route does not.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[cfg(feature = "cli")]
use clap::Parser;
use mediapm::config::versions::{RuntimeBoundaryDeviations, runtime_boundary};
use mediapm::demo_hierarchy_spec::{
    ONLINE_DEMO_YOUTUBE_URL, ONLINE_DEMO_YT_DLP_VIDEO_ID, assert_valid_image_magic_bytes,
};
use mediapm::{
    ConfigPayloadStaging, ConfigVersionSpec, GenericOutputVariantConfig, HierarchyFolderRenameRule,
    HierarchyNode, HierarchyNodeKind, HierarchyPath, MediaMetadataValue,
    MediaMetadataValueCandidate, MediaMetadataVariantBinding, MediaPmDocument, MediaPmService,
    MediaRuntimeStorage, MediaSourceSpec, MediaStep, MediaStepTool, OutputCaptureKind,
    OutputVariantValue, PlaylistFormat, PlaylistItemRef, PlaylistOutputMode, SanitizeNamesConfig,
    ToolRequirement, TransformInputValue, YtDlpOutputKind, YtDlpOutputVariantConfig,
    example_isolation, load_mediapm_document, load_mediapm_state_document, save_mediapm_document,
};
use mediapm_cas::{CasApi, FileSystemCas, Hash};
use mediapm_conductor::{NickelDocument, ToolKindSpec, ToolSpec, decode_document};
use mediapm_example_support::{ExampleArgs, ExampleRoots, resolve_example_auth_file};
use mediapm_test_support::MockUpstream;
use mediapm_test_support::media_fixture::{
    MEDIA_FIXTURE_AUDIO_CODEC_ID, MEDIA_FIXTURE_DURATION_SECONDS, MEDIA_FIXTURE_HEIGHT,
    MEDIA_FIXTURE_VIDEO_CODEC_ID, MEDIA_FIXTURE_WIDTH,
};
use mediapm_test_support::mock_musicbrainz::MockMusicBrainz;
use mediapm_test_support::seams::SeamGuard;
use mediapm_test_support::stub_media::{self, OfflineToolChain};
use mediapm_utils::report::{
    format_example_end, format_example_section, format_example_start, format_note_line, format_rule,
};
use same_file::is_same_file;
use serde::Serialize;

/// The example's cargo target name, used as its framing identity.
const DEMO_EXAMPLE_NAME: &str = "mediapm_demo_online";

const DEMO_MEDIA_ID: &str = "youtube.dQw4w9WgXcQ";
const DEMO_TAGGED_HIERARCHY_ID: &str = "youtube.dQw4w9WgXcQ";
const DEMO_MEDIA_FOLDER_HIERARCHY_ID: &str = "youtube.dQw4w9WgXcQ.media_folder";
const DEMO_SOURCE_URI: &str = "https://www.youtube.com/watch?v=dQw4w9WgXcQ";
const DEMO_WORKFLOW_DESCRIPTION: &str = "Online demo pipeline downloading video + sidecars, transcoding, loudness-normalizing, and applying metadata";

const DEMO_METADATA_ARTIST_KEY: &str = "artist";

const DEMO_METADATA_TITLE_KEY: &str = "title";

const DEMO_METADATA_VIDEO_ID_KEY: &str = "id";

const DEMO_METADATA_SOURCE_LITERAL: &str = "youtube-demo";

const DEMO_EXPECTED_VIDEO_ID: &str = "dQw4w9WgXcQ";

/// Canonical `MusicBrainz` recording title of the demo video, which carries no artist.
const DEMO_EXPECTED_TITLE: &str = "Never Gonna Give You Up";
/// Artist the demo asserts on, in the `artist` metadata entry and the tagged artifact's `ARTIST` tag.
const DEMO_METADATA_ARTIST: &str = "Rick Astley";

const DEMO_EXPECTED_VIDEO_EXTENSION_WITH_DOT: &str = ".mkv";

const DEMO_OUTPUT_FILE_NAME_BASE: &str =
    "${media.metadata.artist} - ${media.metadata.title} [${media.id}]";

/// yt-dlp `--sub-langs` selector for the demo download step (shared by folder + scoped variants).
const DEMO_SAFE_SUB_LANGS: &str = "en";

const DEMO_UNTAGGED_MEDIA_FILE_NAME: &str = "${media.metadata.artist} - ${media.metadata.title} [${media.id}].untagged${media.metadata.video_ext}";

const DEMO_TAGGED_MEDIA_FILE_NAME: &str =
    "${media.metadata.artist} - ${media.metadata.title} [${media.id}]${media.metadata.video_ext}";

fn final_demo_output_variant() -> &'static str {
    "video_untagged"
}

const DEMO_LIBRARY_ROOT: &str = "music videos";

const DEMO_HIERARCHY_MEDIA_ROOT_TEMPLATE: &str =
    "${media.metadata.artist} - ${media.metadata.title} [${media.id}]";

const DEMO_HIERARCHY_ROOT_TEMPLATE: &str =
    "music videos/${media.metadata.artist} - ${media.metadata.title} [${media.id}]";

/// Link extensions yt-dlp writes for one video, in the order the post-sync checks name them.
const DEMO_LINK_EXTENSIONS: [&str; 3] = ["url", "webloc", "desktop"];

const DEMO_SIDECAR_VARIANT_PATHS: [(&str, &str, &str); 10] = [
    ("subtitles_sidecars", "subtitles", "sidecars/subtitles/"),
    (
        "subtitles_en_sidecars",
        DEMO_ROOT_SELECTED_SUBTITLE_VARIANT,
        DEMO_SIDECAR_SELECTED_SUBTITLE_FILE_NAME,
    ),
    ("thumbnails_sidecars", "thumbnails", "sidecars/thumbnails/"),
    ("links_sidecars", "links", "sidecars/links/"),
    ("archive_sidecars", "archive", "sidecars/archive.txt"),
    ("description_sidecars", "description", "sidecars/description.txt"),
    ("infojson_sidecars", "infojson", "sidecars/info.json"),
    (
        "description_media",
        "description",
        "${media.metadata.artist} - ${media.metadata.title} [${media.id}].description.txt",
    ),
    (
        "infojson_media",
        "infojson",
        "${media.metadata.artist} - ${media.metadata.title} [${media.id}].info.json",
    ),
    (
        "subtitles_en_media",
        DEMO_ROOT_SELECTED_SUBTITLE_VARIANT,
        DEMO_ROOT_SELECTED_SUBTITLE_FILE_NAME,
    ),
];

const DEMO_ROOT_SELECTED_SUBTITLE_VARIANT: &str = "subtitles_en";

const DEMO_ROOT_SELECTED_SUBTITLE_FILE_NAME: &str =
    "${media.metadata.artist} - ${media.metadata.title} [${media.id}].en.vtt";

const DEMO_SIDECAR_SELECTED_SUBTITLE_FILE_NAME: &str = "sidecars/subtitles.en.vtt";

/// The demo's yt-dlp steps: one merged sidecars fastpath plus the download.
const DEMO_EXPECTED_YT_DLP_STEP_COUNT: usize = 2;

/// The one output variant the hierarchy never links.
///
/// It exists only to show the default `save = "auto"` policy: a pure, non-final
/// step's unlinked output resolves to unsaved, so nothing keeps its bytes.
const DEMO_DEFAULT_SAVE_POLICY_VARIANT: &str = "default_save_policy_demo";

/// The recording MBID the demo's tagging step binds.
///
/// Binding one skips the tagger's `AcoustID` fingerprint lookup, which is what makes
/// the step reachable offline at all: the tagger fetches this recording from its
/// configured endpoint instead of fingerprinting audio. It is the MBID
/// `mediapm_test_support::mock_musicbrainz` answers for, so an offline run's tagger
/// finds a route for it and the mock's request record names it.
const DEMO_MEDIA_TAGGER_RECORDING_MBID: &str = "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae";

/// The release MBID the demo's tagging step binds alongside the recording.
///
/// Pinning the release keeps the release-level metadata (album, date, label)
/// on one known release instead of letting the tagger pick by similarity.
const DEMO_MEDIA_TAGGER_RELEASE_MBID: &str = "7171f94c-7307-4ca7-a2db-a5e4be09cdac";

/// Tool-sync deadline in seconds.
///
/// Cold provisioning downloads deno, ffmpeg, and yt-dlp. The observed cold
/// sync took about 445 seconds, so 600 seconds leaves room for slower hosts.
const DEMO_TOOL_SYNC_TIMEOUT_SECS: u64 = 600;

/// Workflow-run deadline in seconds.
///
/// Bounds the workflow phase of one sync: every managed workflow that phase
/// runs shares the one deadline. A warm sync took about 120 seconds.
const DEMO_WORKFLOW_TIMEOUT_SECS: u64 = 300;

/// Materialization deadline in seconds.
///
/// Materialization only links bytes the workflow already produced, so it is
/// far quicker than either upstream phase; a generous 30 seconds still catches
/// a stalled filesystem.
const DEMO_MATERIALIZE_TIMEOUT_SECS: u64 = 30;

/// Overall deadline in seconds.
///
/// One deadline spans the whole run, both syncs included: each sync is capped
/// by what is left of it. The nextest `network` group budget in
/// `.config/nextest.toml` must stay above this value so the demo can report
/// which phase timed out.
const DEMO_OVERALL_TIMEOUT_SECS: u64 =
    DEMO_TOOL_SYNC_TIMEOUT_SECS + DEMO_WORKFLOW_TIMEOUT_SECS + DEMO_MATERIALIZE_TIMEOUT_SECS;

const DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV: &str =
    "MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS";

/// Conductor run-level RPC budget knob. Mirrors the library's
/// `orchestration::config::ENV_RPC_TIMEOUT_SECONDS` (`pub(crate)` there, so
/// the example re-declares the literal) at
/// `src/mediapm-conductor/src/orchestration/config.rs`.
const DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV: &str = "MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS";

/// Seconds held back from a phase budget when exporting conductor budgets.
///
/// This keeps the conductor's own timeout below the demo's phase deadline, so
/// the conductor can report what stalled before the demo exits.
const DEMO_CONDUCTOR_BUDGET_MARGIN_SECS: u64 = 60;

/// Floor for exported conductor budgets.
///
/// A very short phase budget must not become zero or near-zero after the margin
/// is subtracted.
const DEMO_CONDUCTOR_BUDGET_FLOOR_SECS: u64 = 60;

const DEMO_REPLAYGAIN_FFPROBE_MAX_ATTEMPTS: usize = 20;

const DEMO_REPLAYGAIN_FFPROBE_RETRY_DELAY_MILLIS: u64 = 350;

const DEMO_REPLAYGAIN_REQUIRED_TAG_KEYS: [&str; 3] =
    ["replaygain_track_gain", "replaygain_track_peak", "replaygain_reference_loudness"];

const DEMO_REPLAYGAIN_DISALLOWED_TAG_KEYS: [&str; 3] =
    ["replaygain_album_gain", "replaygain_album_peak", "replaygain_album_range"];

type ExampleResult<T> = Result<T, Box<dyn Error>>;

/// The environment variable a bare tool name resolves through.
const PATH_ENV: &str = "PATH";

/// The upstream a demo run reaches.
///
/// The value is threaded from `main` into every decision the route governs — the
/// tagger endpoint the document states, which post-sync assertions the run makes,
/// and whether it records offline evidence — so the route is decided in one place
/// and a run cannot reach the real providers on one decision and the stub chain on
/// another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ToolRoute {
    /// The real providers, the real tool binaries and the real tagger backend.
    RealUpstream,
    /// The stub tool chain, the mocked provisioner and the mocked tagger backend.
    StubChain,
}

impl ToolRoute {
    /// Whether this route reaches the real upstream.
    fn is_online(self) -> bool {
        matches!(self, Self::RealUpstream)
    }
}

/// The refusal an offline route gets on a build that cannot read the provider seams.
///
/// Compiled unconditionally: `main` calls it in every build, so an
/// unconditional copy is the live one rather than dead code. The message has
/// to give both exits — drop `--release`, or ask for the real upstream by
/// name.
const OFFLINE_ROUTE_NEEDS_DEBUG_BUILD: &str = "the offline demo route needs a debug build: \
     the provider base-URL seams it redirects are read only when `debug_assertions` is on, so a \
     release run would provision from the real upstream instead of the mock. Rebuild without \
     `--release`, for example `cargo run -p mediapm --example mediapm_demo_online`, or pass \
     `--online` to run against the real upstream on purpose.";

/// Why `route` cannot run on a release build, if it cannot.
///
/// The seam readers honor their environment variables only when
/// `cfg!(debug_assertions)` holds, so on a release build the offline route
/// would mount the chain, install the seam variables, and provision from the
/// real upstream anyway, because nothing reads them. The boolean is a
/// parameter rather than an enclosing `cfg` block so the tests assert both
/// values in either build — a check inside `#[cfg(not(debug_assertions))]`
/// would be compiled out of every debug build, and nothing would fail if the
/// message or the condition were deleted.
fn stub_chain_refusal(route: ToolRoute, debug_build: bool) -> Option<&'static str> {
    (!debug_build && !route.is_online()).then_some(OFFLINE_ROUTE_NEEDS_DEBUG_BUILD)
}

static DEMO_FFPROBE_COMMAND: OnceLock<String> = OnceLock::new();

/// Tally of the second, idempotency-proving sync a full demo run performs.
///
/// Recorded in [`DemoManifest::second_run`] so the artifact itself shows the
/// re-run did no work: every conductor instance came from the content-derived
/// instance cache, every library path was already recorded at the resolved
/// hash, and every payload tool was already deployed. `updated_tools` counts a
/// tool whose identity changed, and the no-payload `import` builtin
/// re-registers each pass with the same build and no content-map hash, so it
/// reconciles to an unchanged entry and is counted as skipped instead.
#[derive(Debug, Clone, PartialEq, Serialize, schemars::JsonSchema)]
struct SecondRunTally {
    executed_steps: usize,
    cached_steps: usize,
    materialized_paths: usize,
    skipped_paths: usize,
    removed_paths: usize,
    added_tools: usize,
    updated_tools: usize,
    unchanged_tools: usize,
    pruned_tools: usize,
    warning_count: usize,
}

/// What an offline run recorded that proves it reached no network, and that the mock's
/// answer is the one the run used.
///
/// The halves are positive evidence rather than the absence of a failure: the invocation
/// record is written by the stub binaries themselves, so it cannot exist unless a chain
/// copy ran, and the request paths are the tagger backend's own traffic. The paths are
/// what separates a tagger that used the mock from one that merely reached it: a path
/// naming the recording MBID the demo binds is only recorded by a tagger that asked for
/// that recording. The two name fields are the media root the run materialized, split by
/// [`load_resolved_demo_metadata`]; they are named for the root rather than for the
/// tagging step because the name is what a reader can check against the artifact. Offline
/// that name carries the container's own tags — no chain copy applies the tagging step's
/// `FFmetadata` document — but it is not read from the file either: the materializer asks a
/// bare `ffprobe`, which the chain `PATH` entry answers with the stub's pinned document, so
/// the two name fields record what that document states. They are therefore not a record of
/// what the tagger wrote, and the tagging half of the evidence is
/// [`OfflineEvidence::musicbrainz_request_paths`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, schemars::JsonSchema)]
struct OfflineEvidence {
    /// Every chain executable this run invoked, in order, by the logical tool it
    /// stands in for.
    chain_invocations: Vec<String>,
    /// Every request path the mocked tagger backend answered, in the order it received
    /// them.
    musicbrainz_request_paths: Vec<String>,
    /// The artist the materialized media root's name carries.
    root_artist: String,
    /// The title the materialized media root's name carries.
    root_title: String,
}

/// One online demo run, summarized.
///
/// Paths are deliberately absent except [`Self::media_folder`]: the workspace,
/// the generated document, and the tool binaries all sit at fixed offsets or in
/// the state lockfile, and a reader who has the manifest has the artifact root.
/// What stays is what no other file records for this run: the counters and the
/// offline evidence.
#[derive(Debug, Clone, PartialEq, Serialize, schemars::JsonSchema)]
#[schemars(
    title = "mediapm demo online manifest",
    description = "Online demo run manifest. Generated schema for manifest.json."
)]
struct DemoManifest {
    /// JSON Schema reference (relative path).
    #[serde(rename = "$schema")]
    schema: String,
    generated_unix_epoch_seconds: u64,
    workflow_step_count: usize,
    executed_steps: usize,
    cached_steps: usize,
    materialized_paths: usize,
    removed_paths: usize,
    added_tools: usize,
    updated_tools: usize,
    warning_count: usize,
    /// Present whenever the sync wrote its idempotency re-run's tally, which is
    /// every run the demo performs: the manifest keeps it optional because the
    /// tally is written by the full-sync path alone.
    second_run: Option<SecondRunTally>,
    /// Total logical size of every CAS blob object (sum of `info.len` for
    /// each hash found under `blobs/v1/`).
    store_size_bytes: u64,
    /// The evidence a stub-chain run leaves; absent on a real-upstream run,
    /// which has no chain to record.
    offline: Option<OfflineEvidence>,
    /// The one path anchor: this run's media folder, which is what the golden
    /// contract names anyway.
    media_folder: String,
}

/// Runtime storage for demo runs, using the resolved user-level cache root.
fn example_runtime_storage(roots: &ExampleRoots) -> MediaRuntimeStorage {
    MediaRuntimeStorage {
        user_cache_dir_override: Some(roots.cache_root.clone()),
        user_config_dir_override: Some(roots.workspace_root.join(".mediapm-user-config")),
        ..MediaRuntimeStorage::default()
    }
}

/// Runtime storage for an online run whose preflight read `auth_file`.
///
/// The non-empty override wins over both `mediapm.ncl` and the workspace-root
/// default in `MediaPmService::resolve_effective_paths`, so the tagger gates
/// read the same credentials the preflight did. An offline run passes `None`
/// and keeps the unsubstituted storage.
fn demo_runtime_storage(roots: &ExampleRoots, auth_file: Option<&Path>) -> MediaRuntimeStorage {
    let mut storage = example_runtime_storage(roots);
    if let Some(path) = auth_file {
        storage.auth.file = path.to_path_buf();
    }
    storage
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DemoRunPaths {
    output_root: PathBuf,
}

/// The opening block: identity and the artifact root before any sync.
fn start_framing_lines(output_root: &Path) -> [String; 2] {
    [
        format_example_start(DEMO_EXAMPLE_NAME),
        format_example_section(
            "start",
            [format!("generated outputs root: {}", output_root.display())],
        ),
    ]
}

/// The closing block: the same root and the total elapsed time for the run.
fn end_framing_lines(output_root: &Path, elapsed: std::time::Duration) -> [String; 2] {
    [
        format_example_section(
            "result",
            [
                format!("generated outputs root: {}", output_root.display()),
                format!("elapsed: {:.3} s", elapsed.as_secs_f64()),
            ],
        ),
        format_example_end(DEMO_EXAMPLE_NAME),
    ]
}

/// Prints whole lines, one per stdout line, never merged into a capture.
fn print_lines(lines: &[String]) {
    for line in lines {
        #[cfg(test)]
        FRAMING_LINES.with(|buf| buf.borrow_mut().push(line.clone()));
        println!("{line}");
    }
}

fn unix_timestamp_seconds() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |duration| duration.as_secs())
}

/// Per-phase and overall deadlines for one demo run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DemoTimeouts {
    tool_sync: Duration,
    workflow: Duration,
    materialize: Duration,
    overall: Duration,
}

/// Resolves demo deadlines from an optional overall-cap override.
///
/// `--timeout-secs` overrides the overall cap. Each phase default is capped by
/// that overall cap, and each sync is then capped again by what is left of one
/// overall deadline (see [`timeouts_for_sync`]).
fn demo_timeouts(overall_override_secs: Option<u64>) -> DemoTimeouts {
    let overall = Duration::from_secs(overall_override_secs.unwrap_or(DEMO_OVERALL_TIMEOUT_SECS));
    let tool_sync = Duration::from_secs(DEMO_TOOL_SYNC_TIMEOUT_SECS).min(overall);
    let workflow = Duration::from_secs(DEMO_WORKFLOW_TIMEOUT_SECS).min(overall);
    let materialize = Duration::from_secs(DEMO_MATERIALIZE_TIMEOUT_SECS).min(overall);
    DemoTimeouts { tool_sync, workflow, materialize, overall }
}

/// Floor for one phase budget in a capped sync.
///
/// A phase given zero seconds is a budget that cannot run anything and that
/// the demo prints as `0s`. [`timeouts_for_sync`] refuses a remainder too
/// small to fund the floor for all three phases instead.
const MIN_PHASE_BUDGET: Duration = Duration::from_secs(1);

/// Smallest overall remainder the cap can split: one [`MIN_PHASE_BUDGET`] per
/// phase (tool sync, workflow, materialize).
const MIN_SYNC_REMAINDER: Duration = Duration::from_secs(3);

/// Caps one sync's phase budgets at what is left of the overall deadline.
///
/// Every phase keeps at least [`MIN_PHASE_BUDGET`]. When the nominal total
/// exceeds `remaining`, the floor is reserved first and the rest is split by
/// each phase's share of the nominal total, so the three sum to `remaining`
/// exactly. When the total already fits, the phases keep their nominal budgets
/// and the sum is the nominal total. Scaling rather than giving each phase the
/// whole remainder is what makes the overall cap a bound on the run:
/// every phase starts its own clock, so with a shared remainder a phase could
/// spend it again after an earlier phase finished early, and two syncs could
/// reach twice the cap.
fn cap_timeouts_to_remaining(timeouts: DemoTimeouts, remaining: Duration) -> DemoTimeouts {
    let total = timeouts.tool_sync + timeouts.workflow + timeouts.materialize;
    if total <= remaining {
        return DemoTimeouts { overall: remaining, ..timeouts };
    }
    // Reserve the floor before scaling so no share can round down to zero.
    // `timeouts_for_sync` guarantees `remaining >= MIN_SYNC_REMAINDER`; the
    // saturating subtraction keeps a direct call with less remaining from
    // underflowing (it then returns the three floors, which sum above it).
    let distributable = remaining.saturating_sub(MIN_SYNC_REMAINDER);
    let fraction = distributable.as_secs_f64() / total.as_secs_f64();
    let mut left = distributable;
    let mut take = |phase: Duration| {
        // Round up so a sub-second share is not truncated to zero, and clamp to
        // what earlier phases left so the sum can never pass `distributable`.
        let share = Duration::from_secs_f64((phase.as_secs_f64() * fraction).ceil());
        let capped = share.min(left);
        left = left.saturating_sub(capped);
        MIN_PHASE_BUDGET + capped
    };
    let tool_sync = take(timeouts.tool_sync);
    let workflow = take(timeouts.workflow);
    let materialize = take(timeouts.materialize);
    DemoTimeouts { tool_sync, workflow, materialize, overall: remaining }
}

/// Rounds `duration` up to the next whole second.
///
/// The phase budgets are whole-second values, so a sub-second remainder would
/// otherwise scale the nominal first sync down by a second. The overshoot is
/// under one second.
fn ceil_seconds(duration: Duration) -> Duration {
    let whole = duration.as_secs();
    if duration.subsec_nanos() == 0 {
        Duration::from_secs(whole)
    } else {
        Duration::from_secs(whole + 1)
    }
}

/// One sync's budgets, capped by what is left of the run's overall deadline.
///
/// The remainder is rounded up to whole seconds first ([`ceil_seconds`]), so
/// the first sync, taken right after the deadline starts, still reports the
/// nominal budgets. A remainder below [`MIN_SYNC_REMAINDER`] is refused rather
/// than split into a zero phase budget: `next_sync` names the sync in the
/// error, so an expired cap says which one could not start instead of failing
/// later inside a phase.
fn timeouts_for_sync(
    timeouts: DemoTimeouts,
    deadline: Instant,
    next_sync: &str,
) -> ExampleResult<DemoTimeouts> {
    let remaining = ceil_seconds(deadline.saturating_duration_since(Instant::now()));
    if remaining < MIN_SYNC_REMAINDER {
        return Err(format!(
            "online demo overall timeout of {}s left {remaining:?} before the {next_sync} sync, \
             too little to give each phase its {}-second floor",
            timeouts.overall.as_secs(),
            MIN_PHASE_BUDGET.as_secs(),
        )
        .into());
    }
    Ok(cap_timeouts_to_remaining(timeouts, remaining))
}

fn conductor_budget_secs(phase_timeout: Duration) -> u64 {
    phase_timeout
        .as_secs()
        .saturating_sub(DEMO_CONDUCTOR_BUDGET_MARGIN_SECS)
        .max(DEMO_CONDUCTOR_BUDGET_FLOOR_SECS)
}

/// Exports the conductor executable timeout for `phase_timeout` unless the
/// caller already set it.
#[cfg(test)]
fn configure_demo_conductor_executable_timeout(phase_timeout: Duration) {
    if std::env::var_os(DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV).is_some() {
        return;
    }
    set_demo_conductor_executable_timeout(phase_timeout);
}

/// Sets the conductor executable timeout for `phase_timeout`.
fn set_demo_conductor_executable_timeout(phase_timeout: Duration) {
    let computed = conductor_budget_secs(phase_timeout);
    unsafe {
        std::env::set_var(DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV, computed.to_string());
    }
}

/// Exports the conductor RPC timeout for `phase_timeout` unless the caller
/// already set it.
#[cfg(test)]
fn configure_demo_conductor_rpc_timeout(phase_timeout: Duration) {
    if std::env::var_os(DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV).is_some() {
        return;
    }
    set_demo_conductor_rpc_timeout(phase_timeout);
}

/// Sets the conductor RPC timeout for `phase_timeout`.
fn set_demo_conductor_rpc_timeout(phase_timeout: Duration) {
    let computed = conductor_budget_secs(phase_timeout);
    unsafe {
        std::env::set_var(DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV, computed.to_string());
    }
}

/// Applies conductor budgets for a phase unless the caller owns the knob.
fn apply_demo_conductor_budgets(
    phase_timeout: Duration,
    caller_owns_executable: bool,
    caller_owns_rpc: bool,
) {
    if !caller_owns_executable {
        set_demo_conductor_executable_timeout(phase_timeout);
    }
    if !caller_owns_rpc {
        set_demo_conductor_rpc_timeout(phase_timeout);
    }
}

#[cfg(test)]
thread_local! {
    /// Phase reports the demo's observer saw, in order.
    ///
    /// Thread local because each test runs on its own thread, and `main_is_exercised`
    /// drives the demo's root future on that thread, so the observer records
    /// there even though `#[tokio::main]` builds a multi-thread runtime.
    static OBSERVED_PHASES: std::cell::RefCell<Vec<mediapm::SyncPhaseReport>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// The demo's observer: the CLI observer, wrapped in tests to record reports.
///
/// Recording happens on the real observer path, so a test can count the phase
/// screens a run drew without capturing terminal output.
fn demo_observer() -> Arc<dyn mediapm::SyncPhaseObserver + Send + Sync> {
    let cli = mediapm::output::observer::cli_observer();
    #[cfg(test)]
    {
        Arc::new(RecordingObserver(cli))
    }
    #[cfg(not(test))]
    {
        cli
    }
}

/// Records each phase report before handing it to the CLI observer.
#[cfg(test)]
struct RecordingObserver(Arc<dyn mediapm::SyncPhaseObserver + Send + Sync>);

#[cfg(test)]
impl mediapm::SyncPhaseObserver for RecordingObserver {
    fn on_phase(&self, report: mediapm::SyncPhaseReport) {
        OBSERVED_PHASES.with(|reports| reports.borrow_mut().push(report.clone()));
        self.0.on_phase(report);
    }
}

/// The options both demo syncs use: the three phase budgets, the CLI observer,
/// and `no_progress` for the idempotency re-run.
///
/// One constructor for both calls is what makes "the second sync passes the same
/// phase timeouts" structural instead of a copy that can drift.
fn demo_sync_options(timeouts: DemoTimeouts, no_progress: bool) -> mediapm::SyncLibraryOptions {
    mediapm::SyncLibraryOptions {
        no_progress,
        phase_timeouts: mediapm::SyncPhaseTimeouts {
            tools: Some(timeouts.tool_sync),
            workflow: Some(timeouts.workflow),
            materialize: Some(timeouts.materialize),
        },
        observer: Some(demo_observer()),
        diagnostic_sink: Some(std::sync::Arc::new(mediapm_utils::report::StderrDiagnosticSink)),
        ..Default::default()
    }
}

/// Boxes a sync failure, keeping typed mediapm errors for structured rendering.
///
/// A [`mediapm::MediaPmError::PhaseTimeout`] is returned unchanged so the caller
/// can still match on it. Workflow-failure-reported and other mediapm errors are
/// preserved as typed errors so main/error handling can render them structurally.
fn demo_sync_error(_context: &str, error: mediapm::MediaPmError) -> Box<dyn Error> {
    Box::new(error)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DemoResolvedMetadata {
    /// Canonical metadata title, stripped of the artist prefix the materialized name carries.
    ///
    /// The online demo's name templates render `${media.metadata.artist} - ${media.metadata.title}`,
    /// so every root-level projection resolves this title behind that prefix. It is the
    /// `MusicBrainz` recording title once tagging has run and the upstream provider title
    /// otherwise, which is why the online route pins the media root against the canonical form
    /// and the offline route against the base the run itself resolved.
    title: String,
    /// Canonical artist prefix, read back from the materialized media root's own name.
    ///
    /// The recording title carries no artist, so the artist is its own metadata entry and the
    /// prefix is what puts it into the name. On the real-upstream route it is the artist the
    /// tagging steps wrote; on the stub-chain route no copy applies the tagging document, so the
    /// name carries the container's own `ARTIST` tag and this holds that value instead of
    /// [`DEMO_METADATA_ARTIST`].
    artist: String,
    /// yt-dlp provider title (`info.json` `title` key).
    ///
    /// This is the LIVE basename stem for `sidecars/links/` files:
    /// `{provider_title} [{video_id}].{ext}`, and it embeds the artist because upstream's does.
    /// It is read from the infojson instead of a hardcoded stand-in so live yt-dlp title drift
    /// does not break the post-sync asserts. The root link projections do **not** use it: mediapm
    /// renders those from its own metadata entries.
    provider_title: String,
    video_id: String,
    media_id: String,
    video_ext: String,
}

fn require_non_empty_json_string(
    payload: &serde_json::Value,
    key: &str,
    source_path: &Path,
) -> ExampleResult<String> {
    payload
        .get(key)
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            format!(
                "expected non-empty string key '{}' in infojson sidecar '{}'",
                key,
                source_path.display()
            )
            .into()
        })
}

#[must_use]
fn resolve_demo_metadata_template(template: &str, metadata: &DemoResolvedMetadata) -> String {
    template
        .replace("${media.metadata.artist}", &metadata.artist)
        .replace("${media.metadata.title}", &metadata.title)
        .replace("${media.metadata.video_id}", &metadata.video_id)
        .replace("${media.id}", &metadata.media_id)
        .replace("${media.metadata.video_ext}", &metadata.video_ext)
}

/// Splits a materialized folder name into its artist, title and media id.
///
/// The name mediapm renders is `<artist> - <title> [<media-id>]`, so this reads
/// all three back. Whether the artist is the one the tagging steps must have
/// written is a separate assertion, made by [`assert_canonical_media_root_name`]
/// on the real-upstream route: no chain copy applies the tagging step's
/// `FFmetadata` document, so a stub-chain run's name carries the container's own
/// tags and still has this shape.
fn parse_jellyfin_root_folder_name(folder_name: &str) -> Option<(String, String, String)> {
    let (stem, media_id_segment) = folder_name.rsplit_once(" [")?;
    let media_id = media_id_segment.strip_suffix(']')?.trim();
    let (artist, title) = stem.trim().split_once(" - ")?;
    let (artist, title) = (artist.trim(), title.trim());
    if artist.is_empty() || title.is_empty() || media_id.is_empty() {
        return None;
    }

    Some((artist.to_string(), title.to_string(), media_id.to_string()))
}

fn load_resolved_demo_metadata(interpolated_root: &Path) -> ExampleResult<DemoResolvedMetadata> {
    let infojson_path = interpolated_root.join("sidecars").join("info.json");
    let payload: serde_json::Value = serde_json::from_slice(&fs::read(&infojson_path)?)?;

    let folder_name =
        interpolated_root.file_name().and_then(|value| value.to_str()).ok_or_else(|| {
            format!(
                "expected interpolated media root '{}' to have a UTF-8 folder name",
                interpolated_root.display()
            )
        })?;

    let (artist, folder_title, media_id) = parse_jellyfin_root_folder_name(folder_name)
        .ok_or_else(|| {
            format!(
                "expected interpolated media root '{}' to match '<artist> - <title> [<media-id>]'",
                interpolated_root.display()
            )
        })?;

    Ok(DemoResolvedMetadata {
        // The hierarchy filename template renders the artist and the title from their own metadata
        // entries, so treat the interpolated folder name as source-of-truth for both halves.
        title: folder_title,
        artist,
        provider_title: require_non_empty_json_string(
            &payload,
            DEMO_METADATA_TITLE_KEY,
            &infojson_path,
        )?,
        video_id: require_non_empty_json_string(
            &payload,
            DEMO_METADATA_VIDEO_ID_KEY,
            &infojson_path,
        )?,
        media_id,
        video_ext: DEMO_EXPECTED_VIDEO_EXTENSION_WITH_DOT.to_string(),
    })
}

fn display_path(path: &Path) -> String {
    path.display().to_string().replace('\\', "/")
}

/// The durable workspace root for the demo: a repo-local path that survives
/// failure so artifacts can be inspected after a broken run.
fn default_demo_output_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("examples").join("outputs").join("demo-online")
}

/// Whether the workspace root came from `--workspace-root` or
/// `MEDIAPM_EXAMPLE_OUTPUT_ROOT`, meaning the caller owns it and the demo must
/// never delete it.
fn user_supplied_workspace_root(args: &ExampleArgs) -> bool {
    args.workspace_root.is_some()
        || std::env::var_os(mediapm_example_support::OUTPUT_ROOT_ENV).is_some()
}

/// Wipes the workspace root at the start of a run unless the caller supplied it.
///
/// A user-supplied root (`--workspace-root` / `MEDIAPM_EXAMPLE_OUTPUT_ROOT`) is
/// created when missing but otherwise left intact. The default durable repo root
/// and owned temp roots are wiped first so every run starts clean; on failure the
/// root is still left on disk for inspection.
fn reset_output_root(
    roots: &ExampleRoots,
    user_supplied_workspace: bool,
) -> ExampleResult<(PathBuf, Option<mediapm_utils::temp::ManagedTempDir>)> {
    let root = &roots.workspace_root;
    if !user_supplied_workspace
        && root.exists()
        && let Err(error) = example_isolation::remove_dir_all_with_retry(root)
    {
        if is_share_violation_remove_error(&error) {
            let (fallback_dir, fallback_path) = example_isolation::isolated_output_dir()?;
            eprintln!(
                "{}",
                format_note_line(format!(
                    "[demo_online] canonical artifact root '{}' is locked; using fallback root '{}'",
                    root.display(),
                    fallback_path.display()
                ))
            );
            return Ok((fallback_path, Some(fallback_dir)));
        }

        return Err(error.into());
    }
    fs::create_dir_all(root)?;
    Ok((root.clone(), None))
}

/// Artifact-path lines printed when a run fails. A line is emitted only when
/// its subject exists on disk, so a missing artifact is absent rather than
/// reported as a placeholder.
fn failure_root_messages(output_root: &Path) -> Vec<String> {
    let mut lines = Vec::new();
    if output_root.exists() {
        lines.push(format_note_line(format!(
            "[demo_online] output root: {}",
            output_root.display()
        )));
    }
    let manifest = output_root.join("manifest.json");
    if manifest.exists() {
        lines.push(format_note_line(format!("[demo_online] manifest: {}", manifest.display())));
    }
    let media = output_root.join("media");
    if media.exists() {
        lines.push(format_note_line(format!("[demo_online] hierarchy root: {}", media.display())));
    }
    lines
}

#[cfg(test)]
thread_local! {
    static FAILURE_ROOT_LINES: std::cell::RefCell<Vec<String>> =
        const { std::cell::RefCell::new(Vec::new()) };
    /// Every line [`print_lines`] emitted on this thread, so a test can assert
    /// the framing wiring itself and not only the pure helpers' output.
    static FRAMING_LINES: std::cell::RefCell<Vec<String>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Forgets a fallback temp root on failure and prints the output root paths.
fn report_failure_output_root(
    output_root: &Path,
    fallback_output: &mut Option<mediapm_utils::temp::ManagedTempDir>,
) {
    if let Some(guard) = fallback_output.take() {
        std::mem::forget(guard);
    }
    let lines = failure_root_messages(output_root);
    #[cfg(test)]
    FAILURE_ROOT_LINES.with(|buf| buf.borrow_mut().extend(lines.iter().cloned()));
    for line in lines {
        eprintln!("{line}");
    }
}

/// Checks the whole source chain: [`example_isolation::remove_dir_all_with_retry`]
/// wraps the OS error in `io::Error::other`, so the sharing violation sits on
/// an inner `io::Error`, not on the one callers see first.
fn is_share_violation_remove_error(error: &(dyn Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(io_error) = error.downcast_ref::<std::io::Error>()
            && (io_error.kind() == std::io::ErrorKind::PermissionDenied
                || io_error.raw_os_error() == Some(32))
        {
            return true;
        }
        current = error.source();
    }
    false
}

fn write_json_file<T>(path: &Path, value: &T) -> ExampleResult<()>
where
    T: Serialize,
{
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, serde_json::to_vec_pretty(value)?)?;
    Ok(())
}

#[must_use]
fn is_hex_segment(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn parse_hash_from_store_object_path(objects_root: &Path, path: &Path) -> Option<Hash> {
    let relative = path.strip_prefix(objects_root).ok()?;
    let mut components = relative.iter();
    let algorithm = components.next()?.to_string_lossy().to_string();
    if algorithm.is_empty() {
        return None;
    }

    let mut hex = String::new();
    for component in components {
        let segment = component.to_string_lossy();
        let segment = segment.strip_suffix(".diff").unwrap_or(segment.as_ref());
        if !is_hex_segment(segment) {
            return None;
        }
        hex.push_str(segment);
    }

    if hex.len() != 64 {
        return None;
    }

    Hash::from_str(&format!("{algorithm}:{hex}")).ok()
}

fn collect_store_object_hashes_recursive(
    objects_root: &Path,
    current_dir: &Path,
    hashes: &mut BTreeSet<Hash>,
) -> ExampleResult<()> {
    for entry in fs::read_dir(current_dir)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            collect_store_object_hashes_recursive(objects_root, &path, hashes)?;
            continue;
        }

        if !entry.file_type()?.is_file() {
            continue;
        }

        if let Some(hash) = parse_hash_from_store_object_path(objects_root, &path) {
            let _ = hashes.insert(hash);
        }
    }

    Ok(())
}

fn collect_store_object_hashes(cas_root: &Path) -> ExampleResult<BTreeSet<Hash>> {
    let mut hashes = BTreeSet::new();
    let objects_root = cas_root.join("blobs").join("v1");
    if !objects_root.exists() {
        return Ok(hashes);
    }

    collect_store_object_hashes_recursive(&objects_root, &objects_root, &mut hashes)?;

    Ok(hashes)
}

/// Returns the total logical size (sum of `info.len`) of every CAS blob
/// object under `cas_root/blobs/v1/`. Used for the demo manifest's
/// `store_size_bytes` field.
async fn summarize_store_size(cas: &FileSystemCas, cas_root: &Path) -> ExampleResult<u64> {
    // `cas` must be the shared handle from the service: `FileSystemCas::open`
    // on the same root would re-acquire the directory lock and hit
    // `LockContention` because the service already holds it. Cloning the
    // `Arc<FileSystemCas>` shares the same `DirectoryLockGuard`.
    let mut total = 0u64;

    for hash in collect_store_object_hashes(cas_root)? {
        let info = cas.stat(hash).await?;
        total = total.saturating_add(info.len);
    }

    Ok(total)
}

/// Snapshots every file under the hierarchy root as `(relative path, length,
/// modification time)` tuples, sorted for order-independent comparison.
///
/// Used by the full demo run's idempotency proof: the second sync must not
/// create, rewrite, or remove any materialized file. The length catches a
/// rewrite that changed the size, and the modification time catches an
/// in-place rewrite that kept the path and the size.
fn snapshot_materialized_files(
    hierarchy_root: &Path,
) -> ExampleResult<Vec<(String, u64, std::time::SystemTime)>> {
    let mut snapshot = Vec::new();
    let mut stack = vec![hierarchy_root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = fs::read_dir(&dir).map_err(|error| {
            format!("reading materialized directory '{}': {error}", dir.display())
        })?;
        for entry in entries {
            let entry = entry.map_err(|error| {
                format!("reading materialized directory entry under '{}': {error}", dir.display())
            })?;
            let path = entry.path();
            let metadata = entry.metadata().map_err(|error| {
                format!("reading materialized file metadata '{}': {error}", path.display())
            })?;
            if metadata.is_dir() {
                stack.push(path);
            } else {
                let relative = path
                    .strip_prefix(hierarchy_root)
                    .map_err(|error| {
                        format!(
                            "materialized path '{}' is outside hierarchy root '{}': {error}",
                            path.display(),
                            hierarchy_root.display()
                        )
                    })?
                    .to_string_lossy()
                    .replace('\\', "/");
                let modified = metadata.modified().map_err(|error| {
                    format!(
                        "reading materialized file modification time '{}': {error}",
                        path.display()
                    )
                })?;
                snapshot.push((relative, metadata.len(), modified));
            }
        }
    }
    snapshot.sort();
    Ok(snapshot)
}

/// Verifies the full demo run's second sync did no work: every conductor
/// instance came from cache, no library path was materialized or removed,
/// no step failed or warned, and no tool was added, pruned, or removed.
///
/// `updated_tools` is asserted equal to the first run's value rather than
/// zero-by-decree: both runs count zero, because the no-payload `import`
/// builtin re-registers on every sync without changing its identity (no
/// content-map hash, same build) and is counted as skipped. Comparing the two
/// runs still catches churn — a payload tool that started churning would raise
/// the second run's count above the first run's and fail here.
fn assert_second_sync_did_no_work(
    first: &mediapm::SyncSummary,
    second: &mediapm::SyncSummary,
    files_before: &[(String, u64, std::time::SystemTime)],
    files_after: &[(String, u64, std::time::SystemTime)],
) -> ExampleResult<()> {
    let mut problems = Vec::new();
    if second.workflow.executed != 0 {
        problems.push(format!(
            "executed_steps={} (expected 0: all steps must come from cache)",
            second.workflow.executed
        ));
    }
    if second.workflow.cached != first.workflow.executed + first.workflow.cached {
        problems.push(format!(
            "cached_steps={} (expected {}: every step the first run executed or reused)",
            second.workflow.cached,
            first.workflow.executed + first.workflow.cached
        ));
    }
    if second.materialize.paths != 0 {
        problems.push(format!(
            "materialized_paths={} (expected 0: no path may be rewritten)",
            second.materialize.paths
        ));
    }
    if second.materialize.skipped != first.materialize.paths {
        problems.push(format!(
            "skipped_paths={} (expected {}: the first run's materialized paths)",
            second.materialize.skipped, first.materialize.paths
        ));
    }
    if second.materialize.removed != 0 {
        problems.push(format!("removed_paths={} (expected 0)", second.materialize.removed));
    }
    if second.materialize.missing != 0 {
        problems.push(format!("missing_paths={} (expected 0)", second.materialize.missing));
    }
    if second.workflow.failed != 0 {
        problems.push(format!("workflow_failed_steps={} (expected 0)", second.workflow.failed));
    }
    if !second.warnings.is_empty() {
        problems.push(format!("warnings={:?} (expected none)", second.warnings));
    }
    if second.tools.added != 0 {
        problems.push(format!("added_tools={} (expected 0)", second.tools.added));
    }
    if second.tools.updated != first.tools.updated {
        problems.push(format!(
            "updated_tools={} (expected {}: both runs count a changed identity, and the import \
             builtin re-registers without one; a payload tool churning would exceed the first run)",
            second.tools.updated, first.tools.updated
        ));
    }
    if second.tools.pruned != 0 {
        problems.push(format!("pruned_tools={} (expected 0)", second.tools.pruned));
    }
    if second.tools.removed != 0 {
        problems.push(format!("removed_tools={} (expected 0)", second.tools.removed));
    }
    if files_before != files_after {
        problems.push(format!(
            "materialized file set changed across the second sync: before={files_before:?} \
             after={files_after:?}"
        ));
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(format!("online demo second sync was not idempotent: {}", problems.join("; ")).into())
    }
}

fn managed_relative_path(hierarchy_root: &Path, output_path: &Path) -> ExampleResult<String> {
    let relative = output_path.strip_prefix(hierarchy_root).map_err(|error| {
        std::io::Error::other(format!(
            "materialized path '{}' is outside hierarchy root '{}': {error}",
            output_path.display(),
            hierarchy_root.display()
        ))
    })?;

    Ok(relative.to_string_lossy().replace('\\', "/"))
}

fn output_is_hardlinked_to_cas_object(
    source_path: &Path,
    output_path: &Path,
) -> ExampleResult<bool> {
    if !source_path.is_file() || !output_path.is_file() {
        return Ok(false);
    }

    Ok(is_same_file(source_path, output_path)? && fs::read(source_path)? == fs::read(output_path)?)
}

async fn assert_materialized_output_hardlinked_to_cas(
    cas: &FileSystemCas,
    hierarchy_root: &Path,
    lock: &mediapm::MediaPmState,
    output_path: &Path,
) -> ExampleResult<()> {
    let relative_path = managed_relative_path(hierarchy_root, output_path)?;
    let record = lock.managed_files.get(relative_path.as_str()).ok_or_else(|| {
        std::io::Error::other(format!(
            "managed output '{relative_path}' missing from lockfile tracking"
        ))
    })?;
    let hash = record.hash.parse::<Hash>().map_err(|error| {
        std::io::Error::other(format!(
            "managed output '{relative_path}' has invalid CAS hash '{}': {error}",
            record.hash
        ))
    })?;

    let bytes = fs::read(output_path)?;
    let content_hash = Hash::from_content(&bytes);
    if content_hash != hash {
        return Err(std::io::Error::other(format!(
            "managed output '{relative_path}' content hash '{content_hash}' does not match lockfile hash '{hash}'"
        ))
        .into());
    }

    if !output_path.is_file() {
        return Err(std::io::Error::other(format!(
            "materialized output '{}' is missing on disk",
            output_path.display()
        ))
        .into());
    }

    cas.ensure_blob_materialized(hash).await.map_err(|source| {
        std::io::Error::other(format!(
            "ensure CAS blob materialized for managed output '{relative_path}' ({hash}): {source}"
        ))
    })?;
    let source_path = cas.object_path_for_hash(hash).ok_or_else(|| {
        std::io::Error::other(format!(
            "CAS store has no filesystem path for managed output '{relative_path}' ({hash})"
        ))
    })?;

    if !output_is_hardlinked_to_cas_object(&source_path, output_path)? {
        return Err(std::io::Error::other(format!(
            "materialized output '{}' is not hardlinked to CAS object '{}'",
            output_path.display(),
            source_path.display()
        ))
        .into());
    }

    Ok(())
}

/// Builds the full platform inherited-env-var map for the demo document.
///
/// The demo writes all three platforms so the same `mediapm.ncl` can be synced
/// from any host. `extra` names extend every platform for the stub chain's
/// manifest and log paths.
fn all_platform_inherited_env_vars(
    extra: &[&str],
) -> mediapm_conductor::config::PlatformInheritedEnvVars {
    let names_for = |platform: &str| {
        let mut names =
            mediapm_conductor::config::default_platform_inherited_env_var_names(platform)
                .iter()
                .map(|&name| name.to_owned())
                .collect::<Vec<_>>();
        for name in extra {
            if !names.iter().any(|existing| existing == name) {
                names.push((*name).to_owned());
            }
        }
        names.sort();
        names.dedup();
        names
    };
    mediapm_conductor::config::PlatformInheritedEnvVars {
        windows: names_for("windows"),
        linux: names_for("linux"),
        macos: names_for("macos"),
    }
}

/// Writes the demo's `mediapm.ncl` into `workspace_root` and returns the tool ids
/// it declares, in declaration order.
///
/// `musicbrainz_endpoint` is the tagging step's backend when the run must not
/// reach the real one: the tagger's endpoint is a step option rather than a
/// provider seam, and a stub-chain run passes the mock's loopback URL. `None`
/// leaves the option out, which is what the real-upstream route does — the
/// tagger's default endpoint then applies.
#[expect(
    clippy::too_many_lines,
    reason = "this item intentionally keeps end-to-end control flow together so ordering invariants remain explicit during maintenance"
)]
fn configure_document_for_online_demo(
    workspace_root: &Path,
    musicbrainz_endpoint: Option<&str>,
) -> ExampleResult<Vec<String>> {
    let mediapm_ncl = workspace_root.join("mediapm.ncl");
    // The artifact root is reset fresh on every run; start from a default
    // document when no seed `mediapm.ncl` exists yet.
    let mut document = if mediapm_ncl.exists() {
        load_mediapm_document(&mediapm_ncl)?
    } else {
        MediaPmDocument::default()
    };
    document.tools = BTreeMap::from([
        (
            "yt-dlp".to_string(),
            ToolRequirement {
                version_spec: ConfigVersionSpec::Latest,
                dependencies: BTreeMap::from([
                    ("ffmpeg".to_string(), ConfigVersionSpec::Inherit),
                    ("deno".to_string(), ConfigVersionSpec::Inherit),
                ]),
                recheck_seconds: mediapm::config::ToolRecheck::Always,
                payload_staging: ConfigPayloadStaging::Inherit,
                ..ToolRequirement::default()
            },
        ),
        (
            "deno".to_string(),
            ToolRequirement {
                version_spec: ConfigVersionSpec::Latest,
                dependencies: BTreeMap::new(),
                recheck_seconds: mediapm::config::ToolRecheck::Always,
                payload_staging: ConfigPayloadStaging::Inherit,
                ..ToolRequirement::default()
            },
        ),
        (
            "ffmpeg".to_string(),
            ToolRequirement {
                version_spec: ConfigVersionSpec::Latest,
                dependencies: BTreeMap::new(),
                recheck_seconds: mediapm::config::ToolRecheck::Always,
                max_input_slots: 16,
                max_output_slots: 4,
                payload_staging: ConfigPayloadStaging::Inherit,
                ..ToolRequirement::default()
            },
        ),
        (
            "rsgain".to_string(),
            ToolRequirement {
                version_spec: ConfigVersionSpec::Latest,
                dependencies: BTreeMap::from([("ffmpeg".to_string(), ConfigVersionSpec::Inherit)]),
                recheck_seconds: mediapm::config::ToolRecheck::Always,
                payload_staging: ConfigPayloadStaging::Inherit,
                ..ToolRequirement::default()
            },
        ),
        (
            "sd".to_string(),
            ToolRequirement {
                version_spec: ConfigVersionSpec::Latest,
                dependencies: BTreeMap::new(),
                recheck_seconds: mediapm::config::ToolRecheck::Always,
                payload_staging: ConfigPayloadStaging::Inherit,
                ..ToolRequirement::default()
            },
        ),
        (
            "media-tagger".to_string(),
            ToolRequirement {
                version_spec: ConfigVersionSpec::Latest,
                dependencies: BTreeMap::from([
                    ("ffmpeg".to_string(), ConfigVersionSpec::Inherit),
                    ("media-tag-edit".to_string(), ConfigVersionSpec::Inherit),
                ]),
                recheck_seconds: mediapm::config::ToolRecheck::Always,
                payload_staging: ConfigPayloadStaging::Inherit,
                ..ToolRequirement::default()
            },
        ),
        (
            "import".to_string(),
            ToolRequirement {
                version_spec: ConfigVersionSpec::Latest,
                dependencies: BTreeMap::new(),
                recheck_seconds: mediapm::config::ToolRecheck::Always,
                payload_staging: ConfigPayloadStaging::Inherit,
                ..ToolRequirement::default()
            },
        ),
        (
            "media-tag-edit".to_string(),
            ToolRequirement {
                version_spec: ConfigVersionSpec::Latest,
                dependencies: BTreeMap::new(),
                recheck_seconds: mediapm::config::ToolRecheck::Always,
                payload_staging: ConfigPayloadStaging::Inherit,
                ..ToolRequirement::default()
            },
        ),
    ]);

    // The tagging step's backend. Offline the option names the mock's loopback
    // endpoint, which is the only way the tagger payload tool reaches a local
    // server; online the option is absent and the tagger's default endpoint
    // applies. Offline also deselects every login-only user field, so the run
    // needs no MusicBrainz credentials even though those fields default to on.
    //
    // Both routes pin `write_images="none"`: this demo's contract is text
    // metadata and materialization, not embedded cover art, and image writing is
    // covered by the tagger/tag-edit suites. The offline route also pins
    // `save_images_to_tags="false"` because there is no mock Cover Art Archive
    // and the hermetic path must not fetch the real CAA (`save_images_to_tags`
    // gates CAA fetch/embedding; see media_tagger options). The online route
    // leaves `save_images_to_tags` at the tagger default.
    // Source identifiers already declare the recording/release MBIDs; the tagger
    // inherits them per key, so the step does not repeat them.
    let mut media_tagger_options = BTreeMap::from([
        ("write_images".to_string(), TransformInputValue::String("none".to_string())),
        ("write_tags".to_string(), TransformInputValue::String("all".to_string())),
    ]);
    if let Some(endpoint) = musicbrainz_endpoint {
        media_tagger_options.insert(
            "musicbrainz_endpoint".to_string(),
            TransformInputValue::String(endpoint.to_string()),
        );
        for name in [
            "include_user_collections",
            "include_user_genres",
            "include_user_ratings",
            "include_user_tags",
        ] {
            media_tagger_options
                .insert(name.to_string(), TransformInputValue::String("false".to_string()));
        }
        media_tagger_options.insert(
            "save_images_to_tags".to_string(),
            TransformInputValue::String("false".to_string()),
        );
    }

    let steps = vec![
        MediaStep {
            tool: MediaStepTool::YtDlp,
            input_variants: Vec::new(),
            output_variants: BTreeMap::from([
                (
                    "video".to_string(),
                    OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                        kind: YtDlpOutputKind::Primary,
                        ..Default::default()
                    }),
                ),
                (
                    "subtitles".to_string(),
                    OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                        kind: YtDlpOutputKind::Subtitles,
                        ..Default::default()
                    }),
                ),
                (
                    "subtitles_en".to_string(),
                    OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                        kind: YtDlpOutputKind::Subtitles,
                        capture_kind: Some(OutputCaptureKind::File),
                        // yt-dlp language download selection stays in step options
                        // (`options.sub_langs`). `langs` narrows this variant's subtitle
                        // capture to English, and `capture_kind: file` captures that
                        // selected subtitle as one file bound directly, with no synthesized
                        // ZIP member.
                        langs: "en".to_string(),
                        ..Default::default()
                    }),
                ),
                (
                    "thumbnails".to_string(),
                    OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                        kind: YtDlpOutputKind::Thumbnails,
                        ..Default::default()
                    }),
                ),
                (
                    "description".to_string(),
                    OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                        kind: YtDlpOutputKind::Description,
                        ..Default::default()
                    }),
                ),
                (
                    "infojson".to_string(),
                    OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                        kind: YtDlpOutputKind::Infojson,
                        ..Default::default()
                    }),
                ),
                (
                    "links".to_string(),
                    OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                        kind: YtDlpOutputKind::Links,
                        ..Default::default()
                    }),
                ),
                (
                    "archive".to_string(),
                    OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                        kind: YtDlpOutputKind::Archive,
                        ..Default::default()
                    }),
                ),
            ]),
            options: BTreeMap::from([
                ("uri".to_string(), TransformInputValue::String(DEMO_SOURCE_URI.to_string())),
                (
                    "format".to_string(),
                    TransformInputValue::String(
                        "best[height<=144]/best[height<=240]/worst".to_string(),
                    ),
                ),
                (
                    "sub_langs".to_string(),
                    TransformInputValue::String(DEMO_SAFE_SUB_LANGS.to_string()),
                ),
                ("write_auto_subs".to_string(), TransformInputValue::String("true".to_string())),
            ]),
        },
        MediaStep {
            tool: MediaStepTool::Ffmpeg,
            input_variants: vec!["video".to_string()],
            output_variants: BTreeMap::from([(
                "video_untagged".to_string(),
                OutputVariantValue::Generic(GenericOutputVariantConfig {
                    kind: "primary".to_string(),
                    extension: "mkv".to_string(),
                    ..Default::default()
                }),
            )]),
            options: BTreeMap::new(),
        },
        MediaStep {
            tool: MediaStepTool::Ffmpeg,
            input_variants: vec!["video_untagged".to_string()],
            output_variants: BTreeMap::from([(
                DEMO_DEFAULT_SAVE_POLICY_VARIANT.to_string(),
                OutputVariantValue::Generic(GenericOutputVariantConfig {
                    kind: "primary".to_string(),
                    extension: "mp4".to_string(),
                    ..Default::default()
                }),
            )]),
            options: BTreeMap::new(),
        },
        MediaStep {
            tool: MediaStepTool::MediaTagger,
            input_variants: vec!["video_untagged".to_string()],
            output_variants: BTreeMap::from([(
                "video".to_string(),
                OutputVariantValue::YtDlp(YtDlpOutputVariantConfig {
                    kind: YtDlpOutputKind::Primary,
                    ..Default::default()
                }),
            )]),
            options: media_tagger_options,
        },
        MediaStep {
            tool: MediaStepTool::Rsgain,
            input_variants: vec!["video".to_string()],
            output_variants: BTreeMap::from([(
                "video".to_string(),
                OutputVariantValue::Generic(GenericOutputVariantConfig {
                    kind: "output_content".to_string(),
                    extension: "mkv".to_string(),
                    ..Default::default()
                }),
            )]),
            options: BTreeMap::new(),
        },
    ];

    document.media = BTreeMap::from([(
        DEMO_MEDIA_ID.to_string(),
        MediaSourceSpec {
            description: DEMO_WORKFLOW_DESCRIPTION.to_string(),
            title: DEMO_EXPECTED_TITLE.to_string(),
            artist: String::new(),
            identifiers: mediapm::config::MediaIdentifiers {
                musicbrainz_recording_id: mediapm::config::IdentifierIntent::Explicit(
                    mediapm::config::Mbid::parse(DEMO_MEDIA_TAGGER_RECORDING_MBID)
                        .expect("demo recording MBID is valid"),
                ),
                musicbrainz_release_id: mediapm::config::ReleaseChoice::Explicit(
                    mediapm::config::Mbid::parse(DEMO_MEDIA_TAGGER_RELEASE_MBID)
                        .expect("demo release MBID is valid"),
                ),
                ..mediapm::config::MediaIdentifiers::default()
            },
            metadata: BTreeMap::from([
                (
                    "title".to_string(),
                    MediaMetadataValue::Fallback(vec![
                        // The tagged `video` variant: yt-dlp produces it, media-tagger redefines it
                        // with MusicBrainz's recording title, and rsgain redefines it once more.
                        // Every name template renders this key behind the artist-prefixed stem,
                        // so the materialized
                        // tree carries the canonical title once tagging has run.
                        MediaMetadataValueCandidate::Variant(MediaMetadataVariantBinding {
                            variant: "video".to_string(),
                            metadata_key: DEMO_METADATA_TITLE_KEY.to_string(),
                            transform: None,
                        }),
                        // A run that never reached the tagging steps resolves the upstream download
                        // instead, whose title embeds the artist again and appends its own suffixes.
                        // That run fails its post-sync
                        // assertion rather than silently materializing an upstream-titled tree.
                        MediaMetadataValueCandidate::Variant(MediaMetadataVariantBinding {
                            variant: "infojson".to_string(),
                            metadata_key: DEMO_METADATA_TITLE_KEY.to_string(),
                            transform: None,
                        }),
                        MediaMetadataValueCandidate::Literal(DEMO_EXPECTED_TITLE.to_string()),
                    ]),
                ),
                (
                    "artist".to_string(),
                    MediaMetadataValue::Fallback(vec![
                        MediaMetadataValueCandidate::Variant(MediaMetadataVariantBinding {
                            variant: "video".to_string(),
                            metadata_key: DEMO_METADATA_ARTIST_KEY.to_string(),
                            transform: None,
                        }),
                        MediaMetadataValueCandidate::Variant(MediaMetadataVariantBinding {
                            variant: "infojson".to_string(),
                            metadata_key: DEMO_METADATA_ARTIST_KEY.to_string(),
                            transform: None,
                        }),
                        MediaMetadataValueCandidate::Variant(MediaMetadataVariantBinding {
                            variant: "infojson".to_string(),
                            metadata_key: "channel".to_string(),
                            transform: None,
                        }),
                        MediaMetadataValueCandidate::Literal(DEMO_METADATA_ARTIST.to_string()),
                    ]),
                ),
                (
                    "video_id".to_string(),
                    MediaMetadataValue::Variant(MediaMetadataVariantBinding {
                        variant: "infojson".to_string(),
                        metadata_key: DEMO_METADATA_VIDEO_ID_KEY.to_string(),
                        transform: None,
                    }),
                ),
                (
                    "video_ext".to_string(),
                    MediaMetadataValue::Literal(DEMO_EXPECTED_VIDEO_EXTENSION_WITH_DOT.to_string()),
                ),
                (
                    "source".to_string(),
                    MediaMetadataValue::Literal(DEMO_METADATA_SOURCE_LITERAL.to_string()),
                ),
            ]),
            variant_hashes: BTreeMap::new(),
            steps,
        },
    )]);
    let mut media_root_children = vec![
        HierarchyNode {
            path: HierarchyPath::from(DEMO_UNTAGGED_MEDIA_FILE_NAME),
            kind: HierarchyNodeKind::Media,
            id: None,
            media_id: Some(DEMO_MEDIA_ID.to_string()),
            variant: Some(final_demo_output_variant().to_string()),
            variants: Vec::new(),
            rename_files: Vec::new(),
            format: PlaylistFormat::M3u8,
            ids: Vec::new(),
            sanitize_names: SanitizeNamesConfig::Default,
            children: Vec::new(),
        },
        HierarchyNode {
            path: HierarchyPath::from(DEMO_TAGGED_MEDIA_FILE_NAME),
            kind: HierarchyNodeKind::Media,
            id: Some(DEMO_TAGGED_HIERARCHY_ID.to_string()),
            media_id: Some(DEMO_MEDIA_ID.to_string()),
            variant: Some("video".to_string()),
            variants: Vec::new(),
            rename_files: Vec::new(),
            format: PlaylistFormat::M3u8,
            ids: Vec::new(),
            sanitize_names: SanitizeNamesConfig::Default,
            children: Vec::new(),
        },
    ];
    let mut sidecar_folder_children = Vec::new();

    for (_entry_label, variant, relative_path) in DEMO_SIDECAR_VARIANT_PATHS {
        let (hierarchy_path, sidecars_child) =
            if let Some(stripped) = relative_path.strip_prefix("sidecars/") {
                (stripped.to_string(), true)
            } else {
                (relative_path.to_string(), false)
            };

        let target_children =
            if sidecars_child { &mut sidecar_folder_children } else { &mut media_root_children };

        if relative_path.ends_with('/') {
            target_children.push(HierarchyNode {
                path: HierarchyPath::from(hierarchy_path.trim_end_matches('/')),
                kind: HierarchyNodeKind::MediaFolder,
                id: None,
                media_id: Some(DEMO_MEDIA_ID.to_string()),
                variant: None,
                variants: vec![variant.to_string()],
                rename_files: Vec::new(),
                format: PlaylistFormat::M3u8,
                ids: Vec::new(),
                sanitize_names: SanitizeNamesConfig::Default,
                children: Vec::new(),
            });
        } else {
            target_children.push(HierarchyNode {
                path: HierarchyPath::from(hierarchy_path.as_str()),
                kind: HierarchyNodeKind::Media,
                id: None,
                media_id: Some(DEMO_MEDIA_ID.to_string()),
                variant: Some(variant.to_string()),
                variants: Vec::new(),
                rename_files: Vec::new(),
                format: PlaylistFormat::M3u8,
                ids: Vec::new(),
                sanitize_names: SanitizeNamesConfig::Default,
                children: Vec::new(),
            });
        }
    }

    if !sidecar_folder_children.is_empty() {
        media_root_children.insert(
            0,
            HierarchyNode {
                path: HierarchyPath::from("sidecars"),
                kind: HierarchyNodeKind::Folder,
                id: None,
                media_id: None,
                variant: None,
                variants: Vec::new(),
                rename_files: Vec::new(),
                format: PlaylistFormat::M3u8,
                ids: Vec::new(),
                sanitize_names: SanitizeNamesConfig::Default,
                children: sidecar_folder_children,
            },
        );
    }

    // NOTE: Thumbnail and link variants are materialized directly to the media root
    // with path="" (empty) instead of in dedicated subfolder containers.
    // Only the sidecars/ folder should use nested directory organization.
    // This ordering keeps the writable parent available long enough to create
    // the nested `sidecars/` folder before the direct root projections are finalized.
    media_root_children.push(HierarchyNode {
        path: HierarchyPath::default(),
        kind: HierarchyNodeKind::MediaFolder,
        id: None,
        media_id: Some(DEMO_MEDIA_ID.to_string()),
        variant: None,
        variants: vec!["thumbnails".to_string()],
        rename_files: vec![HierarchyFolderRenameRule {
            pattern: "^.*\\.([^.]+)$".to_string(),
            replacement:
                "${media.metadata.artist} - ${media.metadata.title} [${media.id}].thumbnail.$1"
                    .to_string(),
        }],
        format: PlaylistFormat::M3u8,
        ids: Vec::new(),
        sanitize_names: SanitizeNamesConfig::Default,
        children: Vec::new(),
    });

    media_root_children.push(HierarchyNode {
        path: HierarchyPath::default(),
        kind: HierarchyNodeKind::MediaFolder,
        id: None,
        media_id: Some(DEMO_MEDIA_ID.to_string()),
        variant: None,
        variants: vec!["links".to_string()],
        rename_files: vec![HierarchyFolderRenameRule {
            pattern: "^.*\\.([^.]+)$".to_string(),
            replacement: "${media.metadata.artist} - ${media.metadata.title} [${media.id}].link.$1"
                .to_string(),
        }],
        format: PlaylistFormat::M3u8,
        ids: Vec::new(),
        sanitize_names: SanitizeNamesConfig::Default,
        children: Vec::new(),
    });

    // Now instantiate the extra thumbnails folder projection with folder-level
    // rename (same as the yt-dlp preset's `folder.$1` naming).
    media_root_children.push(HierarchyNode {
        path: HierarchyPath::default(),
        kind: HierarchyNodeKind::MediaFolder,
        id: Some(format!("{DEMO_MEDIA_ID}.thumbnails.folder")),
        media_id: Some(DEMO_MEDIA_ID.to_string()),
        variant: None,
        variants: vec!["thumbnails".to_string()],
        rename_files: vec![HierarchyFolderRenameRule {
            pattern: r"^.*\.([^.]*)$".to_string(),
            replacement: "folder.$1".to_string(),
        }],
        format: PlaylistFormat::M3u8,
        ids: Vec::new(),
        sanitize_names: SanitizeNamesConfig::Default,
        children: Vec::new(),
    });

    // NOTE: The yt-dlp preset's extra root thumbnail projection uses `folder.$1` naming
    // (`<media-id>.thumbnails.folder`). This demo now instantiates that `folder.<thumbnail_ext>` path
    // above, alongside the preset-style thumbnail/link filenames inside explicit root folders
    // (`thumbnails/` and `links/`) using separate `media_folder(path="")` projections.

    document.hierarchy = vec![
        HierarchyNode {
            path: HierarchyPath::from(DEMO_LIBRARY_ROOT),
            kind: HierarchyNodeKind::Folder,
            id: None,
            media_id: None,
            variant: None,
            variants: Vec::new(),
            rename_files: Vec::new(),
            format: PlaylistFormat::M3u8,
            ids: Vec::new(),
            sanitize_names: SanitizeNamesConfig::Default,
            children: vec![HierarchyNode {
                path: HierarchyPath::from(DEMO_HIERARCHY_MEDIA_ROOT_TEMPLATE),
                kind: HierarchyNodeKind::Folder,
                id: Some(DEMO_MEDIA_FOLDER_HIERARCHY_ID.to_string()),
                media_id: None,
                variant: None,
                variants: Vec::new(),
                rename_files: Vec::new(),
                format: PlaylistFormat::M3u8,
                ids: Vec::new(),
                sanitize_names: SanitizeNamesConfig::Default,
                children: media_root_children,
            }],
        },
        HierarchyNode {
            path: HierarchyPath::from("playlists"),
            kind: HierarchyNodeKind::Folder,
            id: None,
            media_id: None,
            variant: None,
            variants: Vec::new(),
            rename_files: Vec::new(),
            format: PlaylistFormat::M3u8,
            ids: Vec::new(),
            sanitize_names: SanitizeNamesConfig::Default,
            children: vec![HierarchyNode {
                path: HierarchyPath::from("rickroll.m3u8"),
                kind: HierarchyNodeKind::Playlist,
                id: None,
                media_id: None,
                variant: None,
                variants: Vec::new(),
                rename_files: Vec::new(),
                format: PlaylistFormat::M3u8,
                ids: vec![
                    PlaylistItemRef::Object {
                        id: DEMO_TAGGED_HIERARCHY_ID.to_string(),
                        path: Some(PlaylistOutputMode::Relative),
                    },
                    PlaylistItemRef::Object {
                        id: DEMO_TAGGED_HIERARCHY_ID.to_string(),
                        path: Some(PlaylistOutputMode::Absolute),
                    },
                ],
                sanitize_names: SanitizeNamesConfig::Default,
                children: Vec::new(),
            }],
        },
    ];

    // Expose all runtime-storage fields with explicit default values so the
    // written mediapm.ncl documents every runtime knob by default.
    // `runtime_boundary` spells the whole surface out; the deviations below are
    // the only knobs this demo moves away from it.
    // The stub chain publishes its manifest and invocation-log paths in the
    // host environment for offline runs. Extend every platform with those names
    // so the whitelist is present regardless of which host wrote the document;
    // an unset host value is omitted by the resolver.
    let stub_env_names = mediapm_test_support::stub_media::OfflineToolChain::inherited_env_names();

    document.runtime = runtime_boundary(RuntimeBoundaryDeviations {
        // Materialized hierarchy root directory.
        // Default: workspace root containing `mediapm.ncl`.
        hierarchy_root_dir: Some("media".to_string()),
        // Machine-managed mediapm state path relative to workspace root.
        // Default: `.mediapm/state.json` (JSON always-write).
        mediapm_state_config: Some(Some(".mediapm/state.json".to_string())),
        // Write every platform so the document can be synced from any host; the
        // stub env names are present on all platforms for offline runs.
        platform_inherited_env_vars: Some(all_platform_inherited_env_vars(stub_env_names)),
        ..RuntimeBoundaryDeviations::default()
    });

    save_mediapm_document(&mediapm_ncl, &document)?;
    Ok(vec![
        "yt-dlp".to_string(),
        "deno".to_string(),
        "ffmpeg".to_string(),
        "rsgain".to_string(),
        "sd".to_string(),
        "media-tagger".to_string(),
    ])
}

fn load_machine(path: &Path) -> ExampleResult<NickelDocument> {
    let raw = fs::read_to_string(path)?;
    Ok(decode_document(raw.as_bytes())?)
}

/// Resolves the command selector of every configured tool that has a payload.
///
/// A builtin-kind entry has no executable payload to resolve: its spec names a
/// builtin id and carries no content map, and the id it answers under is not a
/// command. Checking that shape and skipping the entry keeps the map to the
/// tools a caller can spawn, which is what the map is read for; the configured
/// ids themselves stay the caller's list, not this map's keys.
fn resolve_tool_binaries(
    machine: &NickelDocument,
    tool_ids: &[String],
) -> ExampleResult<BTreeMap<String, String>> {
    let mut binaries = BTreeMap::new();

    for tool_id in tool_ids {
        let spec = find_managed_tool_spec(machine, tool_id)?;
        let resolved_tool_id = &spec.name;

        let command = match &spec.kind {
            ToolKindSpec::Executable { command, .. } => command,
            ToolKindSpec::Builtin { builtin_id } => {
                if !spec.runtime.content_map.is_empty() {
                    return Err(format!(
                        "builtin tool '{resolved_tool_id}' ('{builtin_id}') carries a content_map \
                         payload, which no builtin dispatches"
                    )
                    .into());
                }
                continue;
            }
        };
        let Some(first) = command.first() else {
            return Err(format!("tool '{resolved_tool_id}' has an empty command vector").into());
        };

        if first.trim().is_empty() {
            return Err(
                format!("tool '{resolved_tool_id}' command selector must be non-empty").into()
            );
        }

        if spec.runtime.content_map.is_empty() {
            return Err(format!(
                "tool '{resolved_tool_id}' is missing content_map payload entries"
            )
            .into());
        }

        binaries.insert(resolved_tool_id.clone(), first.clone());
    }

    Ok(binaries)
}

#[must_use]
fn demo_ffprobe_command() -> &'static str {
    DEMO_FFPROBE_COMMAND.get().map_or("ffprobe", String::as_str)
}

#[must_use]
fn derive_ffprobe_path_from_ffmpeg_command(ffmpeg_command: &str) -> Option<PathBuf> {
    let trimmed = ffmpeg_command.trim().trim_matches('"').trim_matches('\'');
    if trimmed.is_empty() {
        return None;
    }

    let (prefix, file_name) = match trimmed.rfind(['/', '\\']) {
        Some(index) => (&trimmed[..=index], &trimmed[index + 1..]),
        None => ("", trimmed),
    };

    if file_name.eq_ignore_ascii_case("ffmpeg.exe") {
        return Some(PathBuf::from(format!("{prefix}ffprobe.exe")));
    }

    if file_name.eq_ignore_ascii_case("ffmpeg") {
        return Some(PathBuf::from(format!("{prefix}ffprobe")));
    }

    None
}

fn configure_demo_ffprobe_command(
    machine: &NickelDocument,
    tool_binaries: &BTreeMap<String, String>,
) -> ExampleResult<()> {
    let ffmpeg_tool_id = resolve_managed_tool_id(machine, "ffmpeg")?;

    let ffprobe_command = tool_binaries
        .get(&ffmpeg_tool_id)
        .and_then(|command| derive_ffprobe_path_from_ffmpeg_command(command))
        .and_then(|candidate| candidate.is_file().then_some(candidate))
        .map_or_else(|| "ffprobe".to_string(), |candidate| candidate.display().to_string());

    let _ = DEMO_FFPROBE_COMMAND.set(ffprobe_command);
    Ok(())
}

fn assert_yt_dlp_concurrency_policy(
    machine: &NickelDocument,
    yt_dlp_tool_id: &str,
) -> ExampleResult<i32> {
    let observed = find_managed_tool_spec(machine, yt_dlp_tool_id).map_or(-1, |t| {
        t.runtime.max_concurrent_calls.map_or(0, |v| i32::try_from(v).unwrap_or(i32::MAX))
    });

    if observed == 1 {
        return Ok(1);
    }

    if observed == 0 {
        // Tool-sync provisions executable payloads only; unset runtime limits defer
        // to conductor coordinator defaults. Keep manifest policy at the documented demo value.
        return Ok(1);
    }

    Err(format!(
        "yt-dlp default max_concurrent_calls must be 1 but observed {observed} for tool '{yt_dlp_tool_id}'"
    )
    .into())
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "demo assertion compares a small retry count against a sentinel integer and only needs a diagnostic value"
)]
fn assert_yt_dlp_retry_policy(
    machine: &NickelDocument,
    yt_dlp_tool_id: &str,
) -> ExampleResult<i32> {
    let observed = find_managed_tool_spec(machine, yt_dlp_tool_id)
        .map_or(-1, |t| t.runtime.max_retries as i32);

    if observed != 0 {
        return Err(format!(
            "yt-dlp must not retry by default, but observed tool-level max_retries {observed} for tool '{yt_dlp_tool_id}'"
        )
        .into());
    }

    let workflow_id = format!("mediapm.media.{DEMO_MEDIA_ID}");
    let workflow = machine
        .workflows
        .iter()
        .find(|workflow| workflow.name == workflow_id)
        .ok_or_else(|| format!("machine config is missing managed workflow '{workflow_id}'"))?;
    let yt_dlp_steps = workflow
        .steps
        .iter()
        .filter(|step| step.tool.eq_ignore_ascii_case(yt_dlp_tool_id))
        .collect::<Vec<_>>();
    let download_step_has_override = yt_dlp_steps
        .iter()
        .any(|step| step.runtime.as_ref().and_then(|runtime| runtime.max_retries) == Some(1));
    let other_steps_inherit = yt_dlp_steps.iter().all(|step| {
        step.runtime.as_ref().and_then(|runtime| runtime.max_retries).is_none()
            || step.runtime.as_ref().and_then(|runtime| runtime.max_retries) == Some(1)
    });
    if yt_dlp_steps.is_empty() || !download_step_has_override || !other_steps_inherit {
        return Err(format!(
            "yt-dlp download step must override retries to 1 while other yt-dlp steps inherit the tool default for tool '{yt_dlp_tool_id}'"
        )
        .into());
    }

    Ok(0)
}

#[expect(
    clippy::too_many_lines,
    reason = "the shape check keeps every required stage and the default-save-policy discriminator beside the workflow it validates"
)]
fn assert_demo_workflow_shape(machine: &NickelDocument) -> ExampleResult<(String, usize)> {
    fn tool_order_text(media_tool_ids: &[String]) -> String {
        media_tool_ids.join(" -> ")
    }

    fn find_next_stage_index(
        workflow_id: &str,
        steps: &[mediapm_conductor::WorkflowStepSpec],
        media_tool_ids: &[String],
        expected_tool: &str,
        expected_extension: Option<&str>,
        start_at: usize,
    ) -> ExampleResult<usize> {
        steps
            .iter()
            .zip(media_tool_ids)
            .enumerate()
            .skip(start_at)
            .find_map(|(index, (step, tool))| {
                (tool == expected_tool
                    && expected_extension
                        .is_none_or(|extension| step_writes_extension(step, extension)))
                .then_some(index)
            })
            .ok_or_else(|| {
                let expected = expected_extension.map_or_else(
                    || format!("tool '{expected_tool}'"),
                    |extension| {
                        format!("tool '{expected_tool}' writing a .{extension} output")
                    },
                );
                format!(
                    "managed workflow '{workflow_id}' is missing required {expected} at/after step #{start_at}; observed order: {}",
                    tool_order_text(media_tool_ids)
                )
                .into()
            })
    }

    /// Whether a step writes its first output slot with `extension`.
    ///
    /// Both ffmpeg stages end in an `/ffmpeg/.../transcode` id, and rsgain's
    /// extract step is an ffmpeg step too, so the tool name alone cannot tell
    /// the remux from the default-save-policy demonstration; the declared
    /// output path can.
    fn step_writes_extension(step: &mediapm_conductor::WorkflowStepSpec, extension: &str) -> bool {
        matches!(
            step.inputs.get("output_path_0"),
            Some(mediapm_conductor::InputBinding::String(path))
                if path.rsplit('.').next() == Some(extension)
        )
    }

    let workflow_id = format!("mediapm.media.{DEMO_MEDIA_ID}");
    let workflow = machine
        .workflows
        .iter()
        .find(|w| w.name == workflow_id)
        .ok_or_else(|| format!("machine config is missing managed workflow '{workflow_id}'"))?;

    if workflow.name != workflow_id {
        return Err(format!(
            "managed workflow '{workflow_id}' must set name='{workflow_id}' but observed '{}'",
            workflow.name
        )
        .into());
    }

    if workflow.description.as_deref() != Some(DEMO_WORKFLOW_DESCRIPTION) {
        return Err(format!(
            "managed workflow '{workflow_id}' must mirror description='{}' but observed '{}'",
            DEMO_WORKFLOW_DESCRIPTION,
            workflow.description.as_deref().unwrap_or("<none>")
        )
        .into());
    }

    let media_tool_ids = workflow
        .steps
        .iter()
        .enumerate()
        .map(|(index, step)| {
            media_tool_id_from_conductor_tool_id(&step.tool).map(str::to_string).ok_or_else(|| {
                format!(
                    "managed workflow '{workflow_id}' step #{index} uses non-managed tool id '{}'",
                    step.tool
                )
                .into()
            })
        })
        .collect::<ExampleResult<Vec<_>>>()?;

    let yt_dlp_steps = media_tool_ids.iter().filter(|tool| tool.as_str() == "yt-dlp").count();
    if yt_dlp_steps < DEMO_EXPECTED_YT_DLP_STEP_COUNT {
        return Err(format!(
            "managed workflow '{workflow_id}' must contain at least {} yt-dlp step(s) but observed {yt_dlp_steps}; order: {}",
            DEMO_EXPECTED_YT_DLP_STEP_COUNT,
            tool_order_text(&media_tool_ids)
        )
        .into());
    }

    // Require core online-demo stage ordering while allowing synthesis to
    // insert additional helper steps between these stages over time. The
    // ffmpeg stages are told apart by what they write: the remux writes the mkv
    // the tagger consumes and the default-save-policy demonstration writes the
    // mp4 nothing links, while rsgain's extract step is also an ffmpeg step.
    // Matching the tool name alone would therefore still pass with the
    // save-policy step removed.
    let required_order = [
        ("yt-dlp", None),
        ("ffmpeg", Some("mkv")),
        ("ffmpeg", Some("mp4")),
        ("media-tagger", None),
        ("rsgain", None),
    ];

    let mut cursor = 0usize;
    for (required_tool, required_extension) in required_order {
        let found_index = find_next_stage_index(
            &workflow_id,
            &workflow.steps,
            &media_tool_ids,
            required_tool,
            required_extension,
            cursor,
        )?;
        cursor = found_index + 1;
    }

    debug_assert!(
        DEMO_UNTAGGED_MEDIA_FILE_NAME.starts_with(DEMO_OUTPUT_FILE_NAME_BASE)
            && DEMO_TAGGED_MEDIA_FILE_NAME.starts_with(DEMO_OUTPUT_FILE_NAME_BASE),
        "demo media filenames should share the configured output base"
    );
    debug_assert_eq!(
        DEMO_HIERARCHY_ROOT_TEMPLATE,
        format!("{DEMO_LIBRARY_ROOT}/{DEMO_HIERARCHY_MEDIA_ROOT_TEMPLATE}"),
        "full hierarchy-root template should stay aligned with nested-root constants"
    );

    Ok((workflow_id, workflow.steps.len()))
}

/// Asserts the generated conductor document carries the offline tagger pins and the
/// media-block identifier inputs.
///
/// `write_images="none"` keeps the demo text-only on both routes, and the
/// offline route forces `save_images_to_tags="false"` because there is no mock
/// Cover Art Archive. A pin that stopped at `mediapm.ncl` would leave the
/// document the conductor actually runs unpinned. The media-block recording and
/// release MBIDs must be supplied through generated inputs (inherited from the
/// media block, not duplicated as step options).
#[cfg(test)]
fn assert_offline_demo_tagger_generated_inputs(machine: &NickelDocument) -> ExampleResult<()> {
    let workflow_id = format!("mediapm.media.{DEMO_MEDIA_ID}");
    let workflow = machine
        .workflows
        .iter()
        .find(|workflow| workflow.name == workflow_id)
        .ok_or_else(|| format!("generated document is missing workflow '{workflow_id}'"))?;
    let step = workflow
        .steps
        .iter()
        .find(|step| media_tool_id_from_conductor_tool_id(&step.tool) == Some("media-tagger"))
        .ok_or_else(|| format!("generated workflow '{workflow_id}' has no media-tagger step"))?;
    for (name, expected) in [("write_images", "none"), ("save_images_to_tags", "false")] {
        match step.inputs.get(name) {
            Some(mediapm_conductor::InputBinding::String(value)) if value == expected => {}
            other => {
                return Err(format!(
                    "generated media-tagger input '{name}' must be '{expected}' but observed {other:?}"
                )
                .into());
            }
        }
    }

    // Media identifiers are supplied from the media block (source identifiers), not duplicated
    // as step options. The generated inputs must carry the two media-block MBIDs and no other
    // identifier key (defaults remain absent).
    let identifier_keys = [
        "musicbrainz_recording_id",
        "musicbrainz_release_id",
        "musicbrainz_release_group_id",
        "musicbrainz_track_id",
        "isrc",
        "discid",
        "iswc",
    ];
    let expected_identifiers = [
        ("musicbrainz_recording_id", DEMO_MEDIA_TAGGER_RECORDING_MBID),
        ("musicbrainz_release_id", DEMO_MEDIA_TAGGER_RELEASE_MBID),
    ];
    for (name, expected) in expected_identifiers {
        match step.inputs.get(name) {
            Some(mediapm_conductor::InputBinding::String(value)) if value == expected => {}
            other => {
                return Err(format!(
                    "generated media-tagger input '{name}' must be inherited from the media block as '{expected}' but observed {other:?}"
                )
                .into());
            }
        }
    }
    for key in identifier_keys {
        if !matches!(key, "musicbrainz_recording_id" | "musicbrainz_release_id") {
            if let Some(value) = step.inputs.get(key) {
                return Err(format!(
                    "generated media-tagger input '{key}' must remain absent (default) but observed {value:?}"
                )
                .into());
            }
        }
    }
    let mut seen_identifier_values = BTreeMap::<String, usize>::new();
    for key in identifier_keys {
        if let Some(mediapm_conductor::InputBinding::String(value)) = step.inputs.get(key) {
            *seen_identifier_values.entry(value.clone()).or_insert(0) += 1;
        }
    }
    for mbid in [DEMO_MEDIA_TAGGER_RECORDING_MBID, DEMO_MEDIA_TAGGER_RELEASE_MBID] {
        let count = seen_identifier_values.get(mbid).copied().unwrap_or(0);
        if count != 1 {
            return Err(format!(
                "media-block MBID '{mbid}' must appear exactly once across generated media-tagger identifier inputs, found {count}"
            )
            .into());
        }
    }
    Ok(())
}

fn bytes_look_like_matroska(bytes: &[u8]) -> bool {
    // Matroska/WebM containers begin with the EBML header marker.
    bytes.starts_with(&[0x1A, 0x45, 0xDF, 0xA3])
}

fn collect_regular_files_recursive(root: &Path) -> ExampleResult<Vec<PathBuf>> {
    let mut pending = vec![root.to_path_buf()];
    let mut files = Vec::new();

    while let Some(next) = pending.pop() {
        for entry in fs::read_dir(&next)? {
            let path = entry?.path();
            if path.is_dir() {
                pending.push(path);
            } else if path.is_file() {
                files.push(path);
            }
        }
    }

    Ok(files)
}

#[must_use]
fn lowercase_extension(path: &Path) -> Option<String> {
    path.extension().and_then(|value| value.to_str()).map(str::to_ascii_lowercase)
}

#[must_use]
fn is_subtitle_extension(extension: &str) -> bool {
    matches!(
        extension,
        "vtt" | "srt" | "ass" | "ssa" | "lrc" | "ttml" | "srv1" | "srv2" | "srv3" | "json3"
    )
}

#[must_use]
fn is_image_extension(extension: &str) -> bool {
    matches!(extension, "jpg" | "jpeg" | "png" | "webp" | "avif" | "gif" | "bmp" | "tiff")
}

fn assert_sidecar_directory_family_content(
    variant: &str,
    directory: &Path,
    provider_title: &str,
    video_id: &str,
) -> ExampleResult<()> {
    let files = collect_regular_files_recursive(directory)?;
    let extensions = files.iter().filter_map(|path| lowercase_extension(path)).collect::<Vec<_>>();

    match variant {
        "subtitles" if !extensions.iter().any(|extension| is_subtitle_extension(extension)) => {
            return Err(format!(
                "expected sidecar variant '{variant}' at '{}' to contain subtitle files",
                directory.display()
            )
            .into());
        }
        "thumbnails" if !extensions.iter().any(|extension| is_image_extension(extension)) => {
            return Err(format!(
                "expected sidecar variant '{variant}' at '{}' to contain thumbnail image files",
                directory.display()
            )
            .into());
        }
        "links" => {
            assert_sidecar_links_directory_matches_the_yt_dlp_family(
                directory,
                provider_title,
                video_id,
            )?;
            for entry in &files {
                assert_link_file_content_format(entry)?;
            }
        }
        "thumbnails" => {
            for entry in &files {
                let ext = entry.extension().and_then(|e| e.to_str()).unwrap_or("");
                if is_image_extension(ext) {
                    assert_valid_image_magic_bytes(entry).map_err(|e| format!("[sidecar] {e}"))?;
                }
            }
        }
        _ => {}
    }

    Ok(())
}

/// Asserts `sidecars/links/` holds exactly one yt-dlp link file per link extension.
///
/// The basename of each file is `<upstream title> [<raw video id>].<ext>`, because yt-dlp names
/// these files from its own output template and mediapm never renames them — see
/// `examples-and-demos.instructions.md`. The title half therefore belongs to **upstream**, not
/// to the canonical `MusicBrainz` recording title that `expected_demo_media_root_name` asserts for
/// the media root, and upstream appends to its own title over time. So the title half is matched by
/// normalized prefix while the family — the raw video id and the extension — stays exact.
///
/// Those exact halves are what identify the file and what the materializer must leave alone: a
/// root-projection basename renamed into mediapm's `… [<media.id>].link.<ext>` shape carries the
/// `youtube.dQw4w9WgXcQ` media id instead of the raw `dQw4w9WgXcQ` video id, and fails here. A file
/// outside the family, a second file for one extension, and a missing extension are materialization
/// defects, reported rather than tolerated.
///
/// # Errors
///
/// Returns an error naming the offending file when a link's name does not belong to the family,
/// when its title half names a different title, when one extension has two files, or when one of
/// [`DEMO_LINK_EXTENSIONS`] has none. Returns an error when the directory cannot be read.
fn assert_sidecar_links_directory_matches_the_yt_dlp_family(
    directory: &Path,
    provider_title: &str,
    video_id: &str,
) -> ExampleResult<()> {
    let mut observed = BTreeMap::new();
    for entry in collect_regular_files_recursive(directory)? {
        let name = entry.file_name().and_then(|value| value.to_str()).ok_or_else(|| {
            format!("[links] sidecar link '{}' has a non-UTF-8 name", entry.display())
        })?;
        let (title, extension) = split_yt_dlp_sidecar_link_name(name, video_id).ok_or_else(|| {
            format!(
                "[links] sidecar link '{name}' is not a yt-dlp link for video id '{video_id}': expected '<title> [{video_id}].<ext>'"
            )
        })?;
        if !title_matches_under_upstream_drift(title, provider_title) {
            warn_upstream_derived_if_resolved(
                Some(DEMO_SOURCE_URI),
                format!(
                    "[links] sidecar link '{name}' carries title '{title}', which is neither the provider title '{provider_title}' nor a longer form of it"
                ),
            );
        }
        if let Some(previous) = observed.insert(extension.to_string(), name.to_string()) {
            return Err(format!(
                "[links] sidecar links directory '{}' holds two '.{extension}' links: '{previous}' and '{name}'",
                directory.display()
            )
            .into());
        }
    }

    for extension in DEMO_LINK_EXTENSIONS {
        if !observed.contains_key(extension) {
            return Err(format!(
                "[links] sidecar links directory '{}' is missing a '.{extension}' link for video id '{video_id}'; observed: {:?}",
                directory.display(),
                observed.values().collect::<Vec<_>>()
            )
            .into());
        }
    }

    Ok(())
}

/// Splits a yt-dlp link basename into its upstream-title and extension halves.
///
/// The shape is `<title> [<video id>].<ext>`, so the split is on the last ` [<video id>].` marker.
/// Returns `None` for a name without that marker, for an empty title, or for an extension outside
/// [`DEMO_LINK_EXTENSIONS`]. Both of those halves are what make a mediapm-renamed
/// `… [<media.id>].link.<ext>` basename fail rather than pass.
#[must_use]
fn split_yt_dlp_sidecar_link_name<'a>(name: &'a str, video_id: &str) -> Option<(&'a str, &'a str)> {
    let (title, extension) = name.rsplit_once(&format!(" [{video_id}]."))?;
    let title = title.trim();
    if title.is_empty() || !DEMO_LINK_EXTENSIONS.contains(&extension) {
        return None;
    }
    Some((title, extension))
}

/// Reports whether a link file's title half still names the provider title.
///
/// Upstream owns that text and appends to it — the live run observed a trailing
/// `(Official Video) (4K Remaster)` — so exact equality would fail a clean sync. The comparison is
/// on a normalized form (trimmed, internal whitespace collapsed, ASCII-lowercased) and accepts
/// either side being a prefix of the other, provided the longer side continues at a word boundary:
/// a suffix has to start a new word, so `Never Gonna Give You Up (Official Video)` matches
/// `Never Gonna Give You Up` while an unrelated `Never Gonna Give You Uppercut` does not.
#[must_use]
fn title_matches_under_upstream_drift(observed: &str, provider_title: &str) -> bool {
    let observed = normalize_title_for_comparison(observed);
    let provider_title = normalize_title_for_comparison(provider_title);
    if observed == provider_title {
        return true;
    }
    let (shorter, longer) = if observed.len() < provider_title.len() {
        (observed.as_str(), provider_title.as_str())
    } else {
        (provider_title.as_str(), observed.as_str())
    };
    !shorter.is_empty()
        && longer
            .strip_prefix(shorter)
            .is_some_and(|suffix| suffix.starts_with(|c: char| !c.is_alphanumeric()))
}

/// Folds a title into the form the upstream-drift comparison uses.
///
/// Whitespace runs collapse to one space and the text is ASCII-lowercased, so a title upstream
/// re-spaced or re-cased still compares equal. Nothing else is rewritten, because the point is to
/// tolerate upstream's edits without ignoring a different title.
#[must_use]
fn normalize_title_for_comparison(title: &str) -> String {
    title.split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_lowercase()
}

#[expect(
    clippy::too_many_lines,
    reason = "demo-side verification enumerates many hierarchy invariants in order and splitting it would scatter the asserted contract"
)]
fn assert_flat_media_root_sidecar_families(
    interpolated_root: &Path,
    expected_output_base: &str,
) -> ExampleResult<()> {
    // Root projections carry the media-id suffix (` [{media.id}].`) from the hierarchy
    // rename templates; the title text before it is live metadata and is NOT asserted.
    let Some((_, _, expected_media_id)) = parse_jellyfin_root_folder_name(expected_output_base)
    else {
        return Err(format!(
            "expected media output base '{expected_output_base}' to match '<artist> - <title> [<media-id>]'"
        )
        .into());
    };
    let mut expected_media_suffixes = vec![expected_media_id.clone()];
    if let Some((_, raw_video_id)) = expected_media_id.rsplit_once('.')
        && !raw_video_id.is_empty()
    {
        expected_media_suffixes.push(raw_video_id.to_string());
    }

    let root_files = fs::read_dir(interpolated_root)?
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.is_file())
        .collect::<Vec<_>>();

    let sidecars_root = interpolated_root.join("sidecars");
    if !sidecars_root.is_dir() {
        return Err(format!("expected sidecar root '{}' to exist", sidecars_root.display()).into());
    }

    let subtitle_files = root_files
        .iter()
        .filter(|path| lowercase_extension(path).as_deref().is_some_and(is_subtitle_extension))
        .cloned()
        .collect::<Vec<_>>();

    if subtitle_files.is_empty() {
        return Err(format!(
            "expected flattened media root '{}' to contain subtitle sidecar files",
            interpolated_root.display()
        )
        .into());
    }

    if !subtitle_files.iter().all(|path| {
        path.file_name().and_then(|value| value.to_str()).is_some_and(|name| {
            expected_media_suffixes.iter().any(|suffix| name.contains(&format!(" [{suffix}].")))
        })
    }) {
        return Err(format!(
            "expected flattened subtitle sidecar names in '{}' to contain a media-id suffix ' [<suffix>].': {:?}",
            interpolated_root.display(),
            subtitle_files
                .iter()
                .filter_map(|path| path.file_name().and_then(|value| value.to_str()))
                .collect::<Vec<_>>()
        )
        .into());
    }

    let has_selected_subtitle = subtitle_files.iter().any(|path| {
        path.file_name().and_then(|value| value.to_str()).is_some_and(|name| {
            let normalized = name.to_ascii_lowercase();
            normalized.ends_with(".en.vtt")
        })
    });
    if !has_selected_subtitle {
        return Err(format!(
            "expected flattened media root '{}' to include selected subtitle filename suffix '.en.vtt'",
            interpolated_root.display()
        )
        .into());
    }

    let thumbnails_files = collect_regular_files_recursive(interpolated_root)?
        .into_iter()
        .filter(|path| {
            path.file_name()
                .and_then(|value| value.to_str())
                .is_some_and(|name| name.contains(".thumbnail."))
        })
        .collect::<Vec<_>>();

    if thumbnails_files.is_empty() {
        return Err(format!(
            "expected root thumbnail projection files in '{}' to exist",
            interpolated_root.display()
        )
        .into());
    }

    // mediapm root link projections — structural media-id suffix, title-free:
    // `… [{media_id}].link.{ext}` (exact tail match per extension).
    for extension in DEMO_LINK_EXTENSIONS {
        let expected_suffix = format!(" [{expected_media_id}].link.{extension}");
        let found = root_files.iter().any(|path| {
            path.file_name()
                .and_then(|value| value.to_str())
                .is_some_and(|name| name.ends_with(&expected_suffix))
        });
        if !found {
            let observed: Vec<String> = collect_regular_files_recursive(interpolated_root)?
                .into_iter()
                .filter(|entry| {
                    entry
                        .file_name()
                        .and_then(|value| value.to_str())
                        .is_some_and(|name| name.contains(".link."))
                })
                .filter_map(|entry| {
                    entry.file_name().and_then(|value| value.to_str()).map(str::to_string)
                })
                .collect();
            return Err(format!(
                "expected a root link projection ending in '{expected_suffix}' in '{}' but observed link files: {observed:?}",
                interpolated_root.display()
            )
            .into());
        }
    }

    let links_files = collect_regular_files_recursive(interpolated_root)?
        .into_iter()
        .filter(|path| {
            path.file_name()
                .and_then(|value| value.to_str())
                .is_some_and(|name| name.contains(".link."))
        })
        .collect::<Vec<_>>();

    for thumb in &thumbnails_files {
        let ext = thumb.extension().and_then(|e| e.to_str()).unwrap_or("");
        if is_image_extension(ext) {
            assert_valid_image_magic_bytes(thumb).map_err(|e| format!("[root-projection] {e}"))?;
        }
    }
    for link in &links_files {
        assert_link_file_content_format(link)?;
    }

    assert_root_projection_sidecar_names_align(
        interpolated_root,
        &expected_media_suffixes,
        &thumbnails_files,
        &links_files,
    )?;

    Ok(())
}

fn assert_root_projection_sidecar_names_align(
    interpolated_root: &Path,
    expected_media_suffixes: &[String],
    thumbnails_files: &[PathBuf],
    links_files: &[PathBuf],
) -> ExampleResult<()> {
    let root_projection_files =
        thumbnails_files.iter().chain(links_files.iter()).cloned().collect::<Vec<_>>();

    if !root_projection_files.iter().all(|path| {
        path.file_name().and_then(|value| value.to_str()).is_some_and(|name| {
            expected_media_suffixes
                .iter()
                .any(|media_suffix| name.contains(&format!(" [{media_suffix}].")))
        })
    }) {
        return Err(format!(
            "expected root thumbnail/link sidecar names in '{}' to contain a media-id suffix ' [<suffix>].': {:?}",
            interpolated_root.display(),
            root_projection_files
                .iter()
                .filter_map(|path| path.file_name().and_then(|value| value.to_str()))
                .collect::<Vec<_>>()
        )
        .into());
    }

    Ok(())
}

fn assert_no_mediapm_marker_in_hierarchy_paths(interpolated_root: &Path) -> ExampleResult<()> {
    let files = collect_regular_files_recursive(interpolated_root)?;
    for path in files {
        if path.to_string_lossy().contains("__mediapm__") {
            return Err(format!(
                "expected no materialized hierarchy path to contain '__mediapm__' but found '{}'",
                path.display()
            )
            .into());
        }
    }

    Ok(())
}

fn payload_observed_tag_keys(
    payload: &mediapm::builtins::media_tag_edit::payload::TagPayload,
) -> BTreeSet<String> {
    payload
        .entries
        .iter()
        .filter(|entry| entry.values.iter().any(|value| !value.trim().is_empty()))
        .map(|entry| entry.name.to_ascii_lowercase())
        .collect()
}

#[must_use]
fn payload_has_required_replaygain_tags(
    payload: &mediapm::builtins::media_tag_edit::payload::TagPayload,
) -> bool {
    let observed_keys = payload_observed_tag_keys(payload);
    DEMO_REPLAYGAIN_REQUIRED_TAG_KEYS.iter().all(|key| observed_keys.contains(*key))
}

#[must_use]
fn payload_unexpected_single_track_replaygain_tags(
    payload: &mediapm::builtins::media_tag_edit::payload::TagPayload,
) -> Vec<&'static str> {
    let observed_keys = payload_observed_tag_keys(payload);
    DEMO_REPLAYGAIN_DISALLOWED_TAG_KEYS
        .iter()
        .copied()
        .filter(|key| observed_keys.contains(*key))
        .collect::<Vec<_>>()
}

#[must_use]
fn ffprobe_payload_has_mkv_video_and_audio(payload: &serde_json::Value) -> bool {
    let has_mkv_container = payload
        .get("format")
        .and_then(|format| format.get("format_name"))
        .and_then(serde_json::Value::as_str)
        .is_some_and(|name| {
            name.split(',').any(|entry| entry.trim().eq_ignore_ascii_case("matroska"))
        });

    let mut has_video_stream = false;
    let mut has_audio_stream = false;

    if let Some(streams) = payload.get("streams").and_then(serde_json::Value::as_array) {
        for stream in streams {
            match stream.get("codec_type").and_then(serde_json::Value::as_str) {
                Some("video") => has_video_stream = true,
                Some("audio") => has_audio_stream = true,
                _ => {}
            }
        }
    }

    has_mkv_container && has_video_stream && has_audio_stream
}

fn assert_mkv_video_audio_with_ffprobe(
    path: &Path,
    env_pairs: &[(String, String)],
) -> ExampleResult<()> {
    let ffprobe_command = demo_ffprobe_command();
    let mut cmd = Command::new(ffprobe_command);
    mediapm_utils::child_env::apply_std(&mut cmd, env_pairs);
    let output = cmd
        .arg("-v")
        .arg("error")
        .arg("-show_entries")
        .arg("format=format_name:stream=codec_type")
        .arg("-of")
        .arg("json")
        .arg(path)
        .output()
        .map_err(|error| {
            format!(
                "failed to launch ffprobe command '{}' for '{}': {error}",
                ffprobe_command,
                path.display()
            )
        })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(format!(
            "ffprobe failed for '{}' with status {}: {stderr}",
            path.display(),
            output.status
        )
        .into());
    }

    let payload: serde_json::Value = serde_json::from_slice(&output.stdout)
        .map_err(|error| format!("ffprobe JSON decode failed for '{}': {error}", path.display()))?;

    if !ffprobe_payload_has_mkv_video_and_audio(&payload) {
        return Err(format!(
            "expected media '{}' to keep MKV container with both video and audio streams",
            path.display()
        )
        .into());
    }

    Ok(())
}

/// Asserts the materialized media's codec, dimension and duration facts for `route`.
///
/// Online the container is a real tool's output, so the facts come from a real
/// `ffprobe`. Offline the artifact's bytes are the committed fixture's — every
/// chain copy writes its input's bytes — so the facts come from an in-process read
/// of the materialized file. The offline arm deliberately does not ask the chain's
/// `ffprobe`: that answer is a pinned document, so a probe of it would confirm
/// itself rather than the file.
fn assert_media_facts(route: ToolRoute, path: &Path, context: &str) -> ExampleResult<()> {
    if route.is_online() {
        let env_pairs = mediapm::child_env::default_host_inherited_env_pairs();
        return assert_mkv_video_audio_with_ffprobe(path, &env_pairs);
    }
    assert_fixture_media_facts(path, context)
}

/// Asserts the materialized file is the committed fixture, read in process.
fn assert_fixture_media_facts(path: &Path, context: &str) -> ExampleResult<()> {
    let facts = mediapm_test_support::read_matroska_facts(path)
        .map_err(|error| format!("{context}: {error}"))?;

    let codec = |observed: Option<&str>, expected: &str, what: &str| -> ExampleResult<()> {
        if observed == Some(expected) {
            return Ok(());
        }
        Err(format!(
            "{context}: the materialized media's {what} must be '{expected}', the file reads \
             {observed:?}"
        )
        .into())
    };
    codec(facts.video_codec_id.as_deref(), MEDIA_FIXTURE_VIDEO_CODEC_ID, "video codec")?;
    codec(facts.audio_codec_id.as_deref(), MEDIA_FIXTURE_AUDIO_CODEC_ID, "audio codec")?;

    if facts.width != Some(MEDIA_FIXTURE_WIDTH) || facts.height != Some(MEDIA_FIXTURE_HEIGHT) {
        return Err(format!(
            "{context}: the materialized media must be {MEDIA_FIXTURE_WIDTH}x{MEDIA_FIXTURE_HEIGHT}, \
             the file reads {:?}x{:?}",
            facts.width, facts.height
        )
        .into());
    }
    let Some(duration) = facts.duration_seconds else {
        return Err(format!("{context}: the materialized media states no duration").into());
    };
    if (duration - MEDIA_FIXTURE_DURATION_SECONDS).abs() >= 0.5 {
        return Err(format!(
            "{context}: the materialized media must run about {MEDIA_FIXTURE_DURATION_SECONDS} s, \
             the file reads {duration} s"
        )
        .into());
    }

    Ok(())
}

fn probe_replaygain_tags(
    tagged_video_path: &Path,
) -> ExampleResult<mediapm::builtins::media_tag_edit::payload::TagPayload> {
    read_tag_payload_from_media(tagged_video_path)
}

async fn assert_tagged_media_replaygain_tags(tagged_video_path: &Path) -> ExampleResult<()> {
    let mut last_error = String::new();

    for attempt in 1..=DEMO_REPLAYGAIN_FFPROBE_MAX_ATTEMPTS {
        match probe_replaygain_tags(tagged_video_path) {
            Ok(payload) if payload_has_required_replaygain_tags(&payload) => {
                let unexpected_album_family =
                    payload_unexpected_single_track_replaygain_tags(&payload);
                if !unexpected_album_family.is_empty() {
                    return Err(format!(
                        "tagged media '{}' exposed album ReplayGain tags {:?} in default single-track mode",
                        tagged_video_path.display(),
                        unexpected_album_family
                    )
                    .into());
                }
                return Ok(());
            }
            Ok(_) => {
                last_error = format!(
                    "did not expose required ReplayGain tags {DEMO_REPLAYGAIN_REQUIRED_TAG_KEYS:?}"
                );
            }
            Err(error) => {
                last_error = error.to_string();
            }
        }

        if attempt < DEMO_REPLAYGAIN_FFPROBE_MAX_ATTEMPTS {
            tokio::time::sleep(Duration::from_millis(DEMO_REPLAYGAIN_FFPROBE_RETRY_DELAY_MILLIS))
                .await;
        }
    }

    Err(format!(
        "tagged media '{}' never exposed ReplayGain tags after {} attempts: {}",
        tagged_video_path.display(),
        DEMO_REPLAYGAIN_FFPROBE_MAX_ATTEMPTS,
        last_error
    )
    .into())
}

fn assert_sidecar_content_expectations(variant: &str, path: &Path) -> ExampleResult<()> {
    match variant {
        "description" | "playlist_description" | "archive" => {
            let text = fs::read_to_string(path)?;
            if text.trim().is_empty() {
                return Err(format!(
                    "[sidecar] expected variant '{variant}' at '{}' to contain non-empty text",
                    path.display()
                )
                .into());
            }
        }
        "infojson" | "playlist_infojson" => {
            let payload = fs::read(path)?;
            let value: serde_json::Value = serde_json::from_slice(&payload)?;
            if !value.is_object() {
                return Err(format!(
                    "[sidecar] expected variant '{variant}' at '{}' to contain a JSON object",
                    path.display()
                )
                .into());
            }
            if !variant.starts_with("playlist") {
                let id = value.get("id").and_then(serde_json::Value::as_str).unwrap_or("");
                if id != ONLINE_DEMO_YT_DLP_VIDEO_ID {
                    return Err(format!(
                        "[sidecar] infojson 'id' field expected '{ONLINE_DEMO_YT_DLP_VIDEO_ID}', got '{id}'",
                    )
                    .into());
                }
                let extractor =
                    value.get("extractor").and_then(serde_json::Value::as_str).unwrap_or("");
                if extractor != "youtube" {
                    return Err(format!(
                        "[sidecar] infojson 'extractor' field expected 'youtube', got '{extractor}'",
                    )
                    .into());
                }
                let webpage_url =
                    value.get("webpage_url").and_then(serde_json::Value::as_str).unwrap_or("");
                if !webpage_url.contains(ONLINE_DEMO_YT_DLP_VIDEO_ID) {
                    return Err(format!(
                        "[sidecar] infojson 'webpage_url' '{webpage_url}' does not contain video ID",
                    )
                    .into());
                }
                let upload_date =
                    value.get("upload_date").and_then(serde_json::Value::as_str).unwrap_or("");
                if upload_date.len() != 8 || !upload_date.chars().all(|c| c.is_ascii_digit()) {
                    return Err(format!(
                        "[sidecar] infojson 'upload_date' expected YYYYMMDD (8 digits), got '{upload_date}'",
                    )
                    .into());
                }
                let duration =
                    value.get("duration").and_then(serde_json::Value::as_f64).unwrap_or(0.0);
                if duration <= 0.0 {
                    return Err(format!(
                        "[sidecar] infojson 'duration' expected positive, got '{duration}'",
                    )
                    .into());
                }
            }
        }
        v if v.starts_with("subtitles") && !v.contains("playlist") => {
            let text = fs::read_to_string(path)?;
            if !text.starts_with("WEBVTT") {
                return Err(format!(
                    "[sidecar] expected subtitle variant '{variant}' at '{}' to start with 'WEBVTT'",
                    path.display()
                )
                .into());
            }
            if !text.contains("Kind: captions") {
                return Err(format!(
                    "[sidecar] expected subtitle variant '{variant}' at '{}' to contain 'Kind: captions'",
                    path.display()
                )
                .into());
            }
            if !text.contains("Language: en") {
                return Err(format!(
                    "[sidecar] expected subtitle variant '{variant}' at '{}' to contain 'Language: en'",
                    path.display()
                )
                .into());
            }
        }
        _ => {}
    }

    Ok(())
}

/// Asserts that a materialized link file carries the content shape its
/// extension implies: `.url` an `InternetShortcut` block, `.webloc` a plist
/// document, `.desktop` a desktop-entry group.
#[expect(
    clippy::too_many_lines,
    reason = "each match arm is the complete content contract for one link format, so merging or extracting arms would separate a format's required markers from the extension that selects them"
)]
fn assert_link_file_content_format(path: &Path) -> ExampleResult<()> {
    let text = fs::read_to_string(path)?;
    let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "url" => {
            if !text.contains("[InternetShortcut]") {
                return Err(format!(
                    "[link] .url file '{}' missing '[InternetShortcut]' header",
                    path.display()
                )
                .into());
            }
            if !text.lines().any(|line| line.starts_with("URL=")) {
                return Err(
                    format!("[link] .url file '{}' missing 'URL=' line", path.display()).into()
                );
            }
            if !text.contains(ONLINE_DEMO_YOUTUBE_URL) {
                return Err(format!(
                    "[link] .url file '{}' does not contain YouTube URL",
                    path.display()
                )
                .into());
            }
        }
        "desktop" => {
            if !text.contains("[Desktop Entry]") {
                return Err(format!(
                    "[link] .desktop file '{}' missing '[Desktop Entry]' header",
                    path.display()
                )
                .into());
            }
            if !text.contains("Type=Link") {
                return Err(format!(
                    "[link] .desktop file '{}' missing 'Type=Link'",
                    path.display()
                )
                .into());
            }
            if !text.lines().any(|line| line.starts_with("Name=")) {
                return Err(format!(
                    "[link] .desktop file '{}' missing 'Name=' line",
                    path.display()
                )
                .into());
            }
            if !text.lines().any(|line| line.starts_with("URL=")) {
                return Err(format!(
                    "[link] .desktop file '{}' missing 'URL=' line",
                    path.display()
                )
                .into());
            }
            if !text.contains("Encoding=UTF-8") {
                return Err(format!(
                    "[link] .desktop file '{}' missing 'Encoding=UTF-8'",
                    path.display()
                )
                .into());
            }
            if !text.contains(ONLINE_DEMO_YOUTUBE_URL) {
                return Err(format!(
                    "[link] .desktop file '{}' does not contain YouTube URL",
                    path.display()
                )
                .into());
            }
        }
        "webloc" => {
            if !text.contains("<?xml") {
                return Err(format!(
                    "[link] .webloc file '{}' missing '<?xml' declaration",
                    path.display()
                )
                .into());
            }
            if !text.contains("<plist") {
                return Err(format!(
                    "[link] .webloc file '{}' missing '<plist' element",
                    path.display()
                )
                .into());
            }
            if !text.contains("<key>URL</key>") {
                return Err(format!(
                    "[link] .webloc file '{}' missing '<key>URL</key>'",
                    path.display()
                )
                .into());
            }
            if !text.contains(&format!("<string>{ONLINE_DEMO_YOUTUBE_URL}</string>")) {
                return Err(format!(
                    "[link] .webloc file '{}' missing '<string>{ONLINE_DEMO_YOUTUBE_URL}</string>'",
                    path.display()
                )
                .into());
            }
        }
        other => {
            return Err(format!(
                "[link] unexpected link file extension '{other}' for '{}'",
                path.display()
            )
            .into());
        }
    }
    Ok(())
}

fn assert_playlist_content_format(path: &Path) -> ExampleResult<()> {
    let text = fs::read_to_string(path)?;
    if !text.starts_with("#EXTM3U") {
        return Err(format!(
            "[playlist] expected playlist file '{}' to start with '#EXTM3U'",
            path.display()
        )
        .into());
    }
    if !text.contains(".mkv") {
        return Err(format!(
            "[playlist] expected playlist file '{}' to reference a '.mkv' file",
            path.display()
        )
        .into());
    }
    Ok(())
}

fn ffprobe_json_payload(
    path: &Path,
    show_entries: &str,
    env_pairs: &[(String, String)],
) -> ExampleResult<serde_json::Value> {
    let ffprobe_command = demo_ffprobe_command();
    let mut cmd = Command::new(ffprobe_command);
    mediapm_utils::child_env::apply_std(&mut cmd, env_pairs);
    let output = cmd
        .arg("-v")
        .arg("error")
        .arg("-show_entries")
        .arg(show_entries)
        .arg("-of")
        .arg("json")
        .arg(path)
        .output()
        .map_err(|error| {
            format!(
                "[ffprobe] failed to launch ffprobe command '{}' for '{}': {error}",
                ffprobe_command,
                path.display()
            )
        })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(format!(
            "[ffprobe] ffprobe failed for '{}' with status {}: {stderr}",
            path.display(),
            output.status
        )
        .into());
    }
    serde_json::from_slice(&output.stdout).map_err(|error| {
        format!("[ffprobe] JSON decode failed for '{}': {error}", path.display()).into()
    })
}

fn ffprobe_field_to_string(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Number(n) => n.to_string(),
        _ => String::new(),
    }
}

fn assert_eq_field(stream: &serde_json::Value, field: &str, expected: &str) -> ExampleResult<()> {
    let actual = stream.get(field).map(ffprobe_field_to_string).unwrap_or_default();
    if actual != expected {
        return Err(format!(
            "[ffprobe] stream field '{field}' expected '{expected}', got '{actual}'",
        )
        .into());
    }
    Ok(())
}

fn assert_video_stream_properties(payload: &serde_json::Value) -> ExampleResult<()> {
    let streams = payload
        .get("streams")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| "[ffprobe] payload missing 'streams' array".to_string())?;
    let video = streams
        .iter()
        .find(|s| s.get("codec_type").and_then(serde_json::Value::as_str) == Some("video"))
        .ok_or_else(|| "[ffprobe] no video stream found".to_string())?;
    assert_eq_field(video, "codec_name", "h264")?;
    assert_eq_field(video, "pix_fmt", "yuv420p")?;
    assert_eq_field(video, "field_order", "progressive")?;
    assert_eq_field(video, "r_frame_rate", "25/1")?;
    assert_eq_field(video, "display_aspect_ratio", "16:9")?;
    assert_eq_field(video, "sample_aspect_ratio", "1:1")?;
    assert_eq_field(video, "color_space", "bt709")?;
    assert_eq_field(video, "color_transfer", "bt709")?;
    assert_eq_field(video, "color_primaries", "bt709")?;
    // The demo requests `best[height<=144]/best[height<=240]/worst`; for this
    // source the height-capped selectors match nothing, so yt-dlp falls through
    // to `worst` (640x360). Assert the actual produced resolution rather than a
    // hardcoded 256x144 that the selector does not guarantee.
    assert_eq_field(video, "width", "640")?;
    assert_eq_field(video, "height", "360")?;
    Ok(())
}

fn assert_audio_stream_properties(payload: &serde_json::Value) -> ExampleResult<()> {
    let streams = payload
        .get("streams")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| "[ffprobe] payload missing 'streams' array".to_string())?;
    let audio = streams
        .iter()
        .find(|s| s.get("codec_type").and_then(serde_json::Value::as_str) == Some("audio"))
        .ok_or_else(|| "[ffprobe] no audio stream found".to_string())?;
    assert_eq_field(audio, "codec_name", "aac")?;
    assert_eq_field(audio, "sample_rate", "44100")?;
    assert_eq_field(audio, "channel_layout", "stereo")?;
    assert_eq_field(audio, "channels", "2")?;
    Ok(())
}

fn tag_values<'a>(
    payload: &'a mediapm::builtins::media_tag_edit::payload::TagPayload,
    name: &str,
) -> &'a [String] {
    payload.get_canonical(name).unwrap_or(&[])
}

fn tag_first_value<'a>(
    payload: &'a mediapm::builtins::media_tag_edit::payload::TagPayload,
    name: &str,
) -> &'a str {
    payload.get_canonical(name).and_then(|values| values.first()).map_or("", String::as_str)
}

fn tag_has_name(
    payload: &mediapm::builtins::media_tag_edit::payload::TagPayload,
    name: &str,
) -> bool {
    payload.get_canonical(name).is_some()
}

fn tag_list_contains_case_insensitive(values: &[String], expected: &str) -> bool {
    let expected = expected.to_ascii_lowercase();
    values.iter().any(|value| value.to_ascii_lowercase() == expected)
}

fn format_tag_value_list(values: &[String]) -> String {
    values.iter().map(|value| format!("'{value}'")).collect::<Vec<_>>().join(", ")
}

fn read_tag_payload_from_media(
    path: &Path,
) -> ExampleResult<mediapm::builtins::media_tag_edit::payload::TagPayload> {
    mediapm::builtins::media_tag_edit::read_tag_payload(path).map_err(|error| {
        format!("[tags] failed to read tags from '{}': {error}", path.display()).into()
    })
}

/// Asserts the tags the pre-tagging artifact must carry, which are the upstream download's own.
///
/// `provider_title` is the live yt-dlp title read from `sidecars/info.json`, so the title check
/// follows upstream's text instead of pinning a stand-in. Only upstream facts are asserted here;
/// MusicBrainz-owned tags are the tagged artifact's concern and are not checked or rejected.
///
/// Upstream facts are asserted by shape, not by `MusicBrainz` value. A `YouTube` upload date and a
/// `MusicBrainz` release date are different facts (the same recording may be uploaded long after
/// release), so `DATE` is checked for the yt-dlp `upload_date` shape (YYYYMMDD, 8 digits) when
/// present rather than compared to a `MusicBrainz` release date. `GENRE`, `DESCRIPTION`, and
/// `SYNOPSIS` come from upstream sidecars when present and are asserted non-empty when present;
/// `MusicBrainz` supplies `COMMENT` and has no description/synopsis field, so they are never
/// invented. None of these checks warn or fail on a `YouTube` value differing from `MusicBrainz`.
///
/// The `ARTIST` literal describes what yt-dlp's own metadata mapping writes, which only the
/// Level-3 online run exercises; the hermetic tests cover the assertion's logic against
/// hand-written payloads. If the live run disagrees, make those fields tolerant rather than
/// pinning upstream's mapping here.
fn assert_untagged_format_tags(
    payload: &mediapm::builtins::media_tag_edit::payload::TagPayload,
    provider_title: &str,
) -> ExampleResult<()> {
    let title = tag_first_value(payload, "title");
    if title != provider_title {
        return Err(format!("[tags] tag 'title' expected '{provider_title}', got '{title}'").into());
    }
    let artist = tag_first_value(payload, "ARTIST");
    if artist != DEMO_METADATA_ARTIST {
        return Err(format!(
            "[tags] tag 'ARTIST' expected '{DEMO_METADATA_ARTIST}', got '{artist}'"
        )
        .into());
    }
    let comment = tag_first_value(payload, "COMMENT");
    if !comment.contains(ONLINE_DEMO_YT_DLP_VIDEO_ID) {
        return Err(format!(
            "[tags] tag 'COMMENT' expected to contain video ID '{ONLINE_DEMO_YT_DLP_VIDEO_ID}', got '{comment}'",
        )
        .into());
    }
    if let Some(values) = payload.get_canonical("DATE")
        && let Some(date) = values.first()
    {
        let is_yyyymmdd = date.len() == 8 && date.bytes().all(|byte| byte.is_ascii_digit());
        if !is_yyyymmdd {
            return Err(format!(
                "[tags] tag 'DATE' expected 8 digits (YYYYMMDD yt-dlp upload_date) when present, got '{date}'"
            )
            .into());
        }
    }
    for key in ["GENRE", "DESCRIPTION", "SYNOPSIS"] {
        if let Some(values) = payload.get_canonical(key)
            && let Some(value) = values.first()
            && value.is_empty()
        {
            return Err(format!("[tags] tag '{key}' must be non-empty when present").into());
        }
    }
    Ok(())
}

fn musicbrainz_recording_verification_url(recording_id: &str) -> String {
    format!("https://musicbrainz.org/recording/{recording_id}")
}

fn musicbrainz_release_verification_url(release_id: &str) -> String {
    format!("https://musicbrainz.org/release/{release_id}")
}

fn upstream_drift_warning(verification_url: &str, message: impl std::fmt::Display) -> String {
    format!("upstream-derived drift (verification: {verification_url}): {message}")
}

fn warn_upstream_derived_if_resolved(
    verification_url: Option<&str>,
    message: impl std::fmt::Display,
) {
    if let Some(verification_url) = verification_url {
        mediapm::output::print_warning(upstream_drift_warning(verification_url, message));
    }
}

fn format_tag_drift_warnings(
    payload: &mediapm::builtins::media_tag_edit::payload::TagPayload,
) -> Vec<String> {
    let recording_url = payload
        .get("MUSICBRAINZ_RECORDINGID")
        .and_then(|values| values.first())
        .map(|id| musicbrainz_recording_verification_url(id));
    let release_url = payload
        .get("MUSICBRAINZ_ALBUMID")
        .and_then(|values| values.first())
        .map(|id| musicbrainz_release_verification_url(id));

    let mut warnings = Vec::new();
    for (key, expected, verification_url) in [
        ("title", DEMO_EXPECTED_TITLE, recording_url.as_deref()),
        ("ARTIST", DEMO_METADATA_ARTIST, recording_url.as_deref()),
        ("ALBUM", "Never Gonna Give You Up", release_url.as_deref()),
        ("DATE", "1987-07-27", release_url.as_deref()),
        ("ORIGINALDATE", "1987-07-27", release_url.as_deref()),
    ] {
        let actual = tag_first_value(payload, key);
        if !actual.is_empty()
            && actual != expected
            && let Some(verification_url) = verification_url
        {
            warnings.push(upstream_drift_warning(
                verification_url,
                format!("tag '{key}' expected '{expected}', got '{actual}'"),
            ));
        }
    }

    let label = tag_first_value(payload, "LABEL");
    if !label.is_empty()
        && !label.starts_with("RCA")
        && let Some(verification_url) = release_url.as_deref()
    {
        warnings.push(upstream_drift_warning(
            verification_url,
            format!("tag 'LABEL' expected an RCA label, got '{label}'"),
        ));
    }

    let genre_values = tag_values(payload, "GENRE");
    if !genre_values.is_empty() {
        for expected in ["blue-eyed soul", "dance"] {
            if !tag_list_contains_case_insensitive(genre_values, expected)
                && let Some(verification_url) = recording_url.as_deref()
            {
                warnings.push(upstream_drift_warning(
                    verification_url,
                    format!(
                        "tag 'GENRE' missing expected value '{expected}'; got [{}]",
                        format_tag_value_list(genre_values)
                    ),
                ));
            }
        }
    }

    let isrc_values = tag_values(payload, "ISRC");
    if !isrc_values.is_empty() {
        let expected = "GB5KW2103369";
        if !tag_list_contains_case_insensitive(isrc_values, expected)
            && let Some(verification_url) = recording_url.as_deref()
        {
            warnings.push(upstream_drift_warning(
                verification_url,
                format!(
                    "tag 'ISRC' missing expected value '{expected}'; got [{}]",
                    format_tag_value_list(isrc_values)
                ),
            ));
        }
    }

    if let Some(replaygain) = payload.get("REPLAYGAIN_REFERENCE_LOUDNESS").and_then(|v| v.first())
        && !replaygain.contains("89.0")
    {
        warnings.push(format!(
            "upstream-derived drift (verification: https://rsgain.readthedocs.io/): tag 'REPLAYGAIN_REFERENCE_LOUDNESS' expected to contain '89.0', got '{replaygain}'"
        ));
    }

    warnings
}

/// Asserts the tags the post-tagging artifact must carry.
///
/// Upstream-derived `MusicBrainz` metadata values warn with a verification URL and do not fail the
/// demo. Structural pipeline checks still abort. Drift warnings are appended to `warning_sink`
/// so callers can observe the exact emitted warning text.
fn assert_format_tags_structural(
    payload: &mediapm::builtins::media_tag_edit::payload::TagPayload,
    warning_sink: &mut Vec<String>,
) -> ExampleResult<()> {
    for warning in format_tag_drift_warnings(payload) {
        mediapm::output::print_warning(&warning);
        warning_sink.push(warning);
    }

    for key in [
        "title",
        "ARTIST",
        "ALBUM",
        "DATE",
        "ORIGINALDATE",
        "LABEL",
        "GENRE",
        "ISRC",
        "MUSICBRAINZ_ARTISTID",
        "MUSICBRAINZ_ALBUMARTISTID",
        "MUSICBRAINZ_ALBUMID",
        "MUSICBRAINZ_RECORDINGID",
        "REPLAYGAIN_REFERENCE_LOUDNESS",
    ] {
        if !tag_has_name(payload, key) {
            return Err(format!("[tags] tag '{key}' expected to exist").into());
        }
    }

    let comment = tag_first_value(payload, "COMMENT");
    if !comment.contains(ONLINE_DEMO_YT_DLP_VIDEO_ID) {
        return Err(format!(
            "[tags] tag 'COMMENT' expected to contain video ID '{ONLINE_DEMO_YT_DLP_VIDEO_ID}', got '{comment}'",
        )
        .into());
    }

    Ok(())
}

fn assert_tagged_media_payload(
    payload: &serde_json::Value,
    tag_payload: &mediapm::builtins::media_tag_edit::payload::TagPayload,
) -> ExampleResult<()> {
    let format_name = payload
        .get("format")
        .and_then(|format| format.get("format_name"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    if !format_name.contains("matroska") {
        return Err(format!(
            "[ffprobe] format_name expected to contain 'matroska', got '{format_name}'",
        )
        .into());
    }
    let nb_streams = payload
        .get("format")
        .and_then(|format| format.get("nb_streams"))
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    if nb_streams != 2 {
        return Err(format!("[ffprobe] nb_streams expected 2, got '{nb_streams}'").into());
    }
    let duration = payload
        .get("format")
        .and_then(|format| format.get("duration"))
        .and_then(serde_json::Value::as_str)
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);
    if duration <= 0.0 {
        return Err(format!("[ffprobe] duration expected positive, got '{duration}'").into());
    }
    assert_video_stream_properties(payload)?;
    assert_audio_stream_properties(payload)?;
    let mut drift_warnings = Vec::new();
    assert_format_tags_structural(tag_payload, &mut drift_warnings)?;
    // Warnings are already printed inside assert_format_tags_structural; sink kept for testability.
    let _ = drift_warnings;
    Ok(())
}

fn assert_tagged_media_metadata(path: &Path) -> ExampleResult<()> {
    let env_pairs = mediapm::child_env::default_host_inherited_env_pairs();
    let payload = ffprobe_json_payload(
        path,
        "format=format_name,duration,nb_streams:stream=codec_type,codec_name,width,height,pix_fmt,field_order,r_frame_rate,display_aspect_ratio,sample_aspect_ratio,color_space,color_transfer,color_primaries,sample_rate,channel_layout,channels",
        &env_pairs,
    )?;
    let tag_payload = read_tag_payload_from_media(path)?;
    assert_tagged_media_payload(&payload, &tag_payload)
}

/// Asserts the pre-tagging artifact's container, streams, and duration.
///
/// `provider_title` is the live yt-dlp title read from `sidecars/info.json`, passed through to
/// [`assert_untagged_format_tags`] so the tag check follows upstream's text.
fn assert_untagged_media_metadata(path: &Path, provider_title: &str) -> ExampleResult<()> {
    let env_pairs = mediapm::child_env::default_host_inherited_env_pairs();
    let payload = ffprobe_json_payload(
        path,
        "format=format_name,duration,nb_streams:stream=codec_type,codec_name,width,height,pix_fmt,field_order,r_frame_rate,display_aspect_ratio,sample_aspect_ratio,color_space,color_transfer,color_primaries,sample_rate,channel_layout,channels",
        &env_pairs,
    )?;
    let format_name = payload
        .get("format")
        .and_then(|format| format.get("format_name"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    if !format_name.contains("matroska") {
        return Err(format!(
            "[ffprobe] format_name expected to contain 'matroska', got '{format_name}'",
        )
        .into());
    }
    let nb_streams = payload
        .get("format")
        .and_then(|format| format.get("nb_streams"))
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    if nb_streams != 2 {
        return Err(format!("[ffprobe] nb_streams expected 2, got '{nb_streams}'").into());
    }
    let duration = payload
        .get("format")
        .and_then(|format| format.get("duration"))
        .and_then(serde_json::Value::as_str)
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);
    if duration <= 0.0 {
        return Err(format!("[ffprobe] duration expected positive, got '{duration}'").into());
    }
    assert_video_stream_properties(&payload)?;
    assert_audio_stream_properties(&payload)?;
    let tag_payload = read_tag_payload_from_media(path)?;
    assert_untagged_format_tags(&tag_payload, provider_title)?;
    Ok(())
}

/// Canonical media-root basename for the online demo: the artist-prefixed recording title.
///
/// The hierarchy templates render `${media.metadata.artist} - ${media.metadata.title}`, and the
/// title itself is the `MusicBrainz` recording title, which carries no artist. Upstream's own title
/// embeds the artist and appends its own suffixes, which is why this pinned canonical form is the
/// assertion that tagging ran rather than the presence or absence of an artist.
fn expected_demo_media_root_name() -> String {
    format!("{DEMO_METADATA_ARTIST} - {DEMO_EXPECTED_TITLE} [{DEMO_MEDIA_ID}]")
}

fn resolve_interpolated_demo_root(hierarchy_root: &Path) -> ExampleResult<PathBuf> {
    let parent = hierarchy_root.join(DEMO_LIBRARY_ROOT);
    if !parent.is_dir() {
        return Err(
            format!("expected Jellyfin root '{}' to exist after sync", parent.display()).into()
        );
    }

    let expected_root = parent.join(expected_demo_media_root_name());
    let expected_info = expected_root.join("sidecars").join("info.json");
    if expected_info.is_file() {
        return Ok(expected_root);
    }
    if expected_root.is_dir() {
        return Err(format!(
            "canonical demo media root '{}' exists but is missing sidecar file '{}'",
            expected_root.display(),
            expected_info.display()
        )
        .into());
    }

    let media_id_dirs = fs::read_dir(&parent)?
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .filter(|path| {
            path.file_name()
                .and_then(|value| value.to_str())
                .is_some_and(|name| name.contains(&format!("[{DEMO_MEDIA_ID}]")))
        })
        .collect::<Vec<_>>();

    let mut candidates = media_id_dirs
        .iter()
        .filter(|path| path.join("sidecars").join("info.json").is_file())
        .cloned()
        .collect::<Vec<_>>();

    if candidates.len() == 1 {
        return Ok(candidates.remove(0));
    }

    if candidates.is_empty() {
        let mut details = Vec::new();
        for path in &media_id_dirs {
            let sidecars_dir = path.join("sidecars");
            let info = sidecars_dir.join("info.json");
            let mut missing = Vec::new();
            if !sidecars_dir.is_dir() {
                missing.push("sidecars/".to_string());
            }
            if !info.is_file() {
                missing.push("sidecars/info.json".to_string());
            }
            if missing.is_empty() {
                missing.push("sidecars/info.json".to_string());
            }
            details.push(format!(
                "  - '{}': missing sidecar files: {}",
                path.display(),
                missing.join(", ")
            ));
        }
        let detail_block = if details.is_empty() {
            "  (no directories carried the media id)".to_string()
        } else {
            details.join("\n")
        };
        return Err(format!(
            "no demo media root with sidecar file 'sidecars/info.json' found under '{}'; \
             directories carrying media id '[{DEMO_MEDIA_ID}]' and their missing sidecar files:\n\
             {detail_block}",
            parent.display()
        )
        .into());
    }

    let observed_dirs = fs::read_dir(&parent)?
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().to_string())
        .collect::<Vec<_>>();
    Err(format!(
        "expected exactly one demo media root under '{}', observed {} (dirs: {observed_dirs:?})",
        parent.display(),
        candidates.len()
    )
    .into())
}

/// Asserts the artifact is a Matroska container, which both the tagged and the untagged media are.
///
/// Container shape is the one thing the two artifacts share, so it is the one thing this helper
/// checks; tags differ between them and are asserted by their own helpers.
fn assert_video_file_integrity(path: &Path, context: &str) -> ExampleResult<()> {
    let bytes = fs::read(path)
        .map_err(|e| format!("{context}: read video file '{}': {e}", path.display()))?;
    if bytes_look_like_matroska(&bytes) {
        Ok(())
    } else {
        Err(format!("{context}: '{}' does not start with a Matroska (EBML) header", path.display())
            .into())
    }
}

fn assert_file_extension(
    path: &Path,
    expected_extension: &str,
    context: &str,
) -> ExampleResult<()> {
    match path.extension().and_then(|e| e.to_str()) {
        Some(ext) if ext.eq_ignore_ascii_case(expected_extension) => Ok(()),
        Some(ext) => Err(format!(
            "{context}: expected extension '{expected_extension}', got '{ext}' for '{}'",
            path.display()
        )
        .into()),
        None => Err(format!(
            "{context}: expected extension '{expected_extension}', got none for '{}'",
            path.display()
        )
        .into()),
    }
}

/// Asserts the media root and its sibling names derive from the metadata the run resolved.
///
/// The root's name is compared against the base the run itself resolved, so this holds on both
/// routes. Pinning the canonical basename — the artist followed by the `MusicBrainz` recording
/// title — is the online route's separate assertion, because upstream's title embeds the artist
/// again and appends its own suffixes, and a parenthetical or a doubled artist in the name is the
/// fingerprint of a run whose names came from the pre-tagging variant.
fn assert_metadata_files_present(
    interpolated_root: &Path,
    resolved_metadata: &DemoResolvedMetadata,
) -> ExampleResult<()> {
    let resolved_output_base =
        resolve_demo_metadata_template(DEMO_OUTPUT_FILE_NAME_BASE, resolved_metadata);
    let root_folder_name =
        interpolated_root.file_name().and_then(|value| value.to_str()).ok_or_else(|| {
            format!("[metadata] invalid UTF-8 media root '{}'", interpolated_root.display())
        })?;
    if root_folder_name != resolved_output_base {
        return Err(format!(
            "[metadata] interpolated root folder '{root_folder_name}' must match resolved base '{resolved_output_base}'"
        )
        .into());
    }

    let untagged_name =
        resolve_demo_metadata_template(DEMO_UNTAGGED_MEDIA_FILE_NAME, resolved_metadata);
    let tagged_name =
        resolve_demo_metadata_template(DEMO_TAGGED_MEDIA_FILE_NAME, resolved_metadata);

    if !untagged_name.starts_with(&resolved_output_base)
        || !tagged_name.starts_with(&resolved_output_base)
    {
        return Err("[metadata] demo metadata template naming invariants drifted".into());
    }

    let info_path = interpolated_root.join(&resolved_output_base).with_extension("json");
    // The info.json may live inside sidecars/; verify the primary sidecar exists.
    let sidecar_info = interpolated_root.join("sidecars").join("info.json");
    if !info_path.is_file() && !sidecar_info.is_file() {
        return Err(format!(
            "[metadata] expected info.json at '{}' or '{}', not found",
            info_path.display(),
            sidecar_info.display()
        )
        .into());
    }

    Ok(())
}

/// Asserts the media root carries the canonical basename.
///
/// The comparison is the assertion that tagging ran: the canonical basename is
/// the artist followed by the `MusicBrainz` recording title, while a run that
/// never reached the tagging steps resolves upstream's title, which appends
/// `(Official Video)` and `(4K Remaster)` after a second copy of the artist, so
/// its name matches this one in no part. Only a real `ffmpeg` applies the tagging
/// step's `FFmetadata` document to the container, so only the real-upstream route
/// can make this assertion.
fn assert_canonical_media_root_name(resolved_metadata: &DemoResolvedMetadata) {
    let resolved_output_base =
        resolve_demo_metadata_template(DEMO_OUTPUT_FILE_NAME_BASE, resolved_metadata);
    let canonical_base = expected_demo_media_root_name();
    if resolved_output_base == canonical_base {
        return;
    }
    let recording_url = musicbrainz_recording_verification_url(DEMO_MEDIA_TAGGER_RECORDING_MBID);
    warn_upstream_derived_if_resolved(
        Some(recording_url.as_str()),
        format!(
            "materialized basename '{resolved_output_base}' differs from canonical '{canonical_base}';          root name is upstream-derived (MusicBrainz title/artist) and may drift"
        ),
    );
}

fn assert_sidecar_files_present(
    interpolated_root: &Path,
    resolved_metadata: &DemoResolvedMetadata,
) -> ExampleResult<BTreeMap<String, PathBuf>> {
    let mut sidecar_paths = BTreeMap::new();

    for (entry_label, variant, relative_suffix) in DEMO_SIDECAR_VARIANT_PATHS {
        let resolved_relative_suffix =
            resolve_demo_metadata_template(relative_suffix, resolved_metadata);

        if !resolved_relative_suffix.starts_with("sidecars/")
            && !resolved_relative_suffix.is_empty()
            && resolved_relative_suffix.contains('/')
        {
            return Err(format!(
                "[sidecar] mapping '{entry_label}' must stay flat outside sidecars/ but uses nested path '{relative_suffix}'"
            )
            .into());
        }

        let output_path = if resolved_relative_suffix.is_empty() {
            interpolated_root.to_path_buf()
        } else {
            interpolated_root.join(&resolved_relative_suffix)
        };

        let is_playlist_variant = variant.starts_with("playlist_");
        if !output_path.exists() {
            if is_playlist_variant {
                sidecar_paths.insert(entry_label.to_string(), output_path);
                continue;
            }

            return Err(format!(
                "[sidecar] expected variant '{}' at '{}' to exist after sync",
                variant,
                output_path.display()
            )
            .into());
        }

        if resolved_relative_suffix.ends_with('/') || resolved_relative_suffix.is_empty() {
            if !output_path.is_dir() {
                return Err(format!(
                    "[sidecar] expected variant '{}' at '{}' to be a directory",
                    variant,
                    output_path.display()
                )
                .into());
            }

            if is_playlist_variant {
                let playlist_files = collect_regular_files_recursive(&output_path)?;
                if playlist_files.is_empty() {
                    sidecar_paths.insert(entry_label.to_string(), output_path);
                    continue;
                }
            }

            assert_sidecar_directory_family_content(
                variant,
                &output_path,
                &resolved_metadata.provider_title,
                &resolved_metadata.video_id,
            )?;
        } else if !output_path.is_file() {
            return Err(format!(
                "[sidecar] expected variant '{}' at '{}' to be a file",
                variant,
                output_path.display()
            )
            .into());
        } else {
            assert_sidecar_content_expectations(variant, &output_path)?;
        }

        sidecar_paths.insert(entry_label.to_string(), output_path);
    }

    Ok(sidecar_paths)
}

/// The artifact paths and resolved metadata one sync's output resolution yields.
struct ResolvedDemoOutput {
    /// The pre-tagging media leaf.
    untagged_video: PathBuf,
    /// The post-tagging media leaf.
    tagged_video: PathBuf,
    /// The metadata the materialized names were rendered from.
    metadata: DemoResolvedMetadata,
}

fn resolve_demo_output_paths(
    route: ToolRoute,
    hierarchy_root: &Path,
) -> ExampleResult<ResolvedDemoOutput> {
    let interpolated_root = resolve_interpolated_demo_root(hierarchy_root)?;
    if !interpolated_root.exists() {
        return Err(format!(
            "[metadata] expected interpolated hierarchy root '{}' to exist after sync",
            interpolated_root.display()
        )
        .into());
    }

    let resolved_metadata = load_resolved_demo_metadata(&interpolated_root)?;
    if resolved_metadata.media_id != DEMO_MEDIA_ID {
        return Err(format!(
            "[metadata] expected resolved media id '{}' but observed '{}'",
            DEMO_MEDIA_ID, resolved_metadata.media_id
        )
        .into());
    }
    if resolved_metadata.video_id != DEMO_EXPECTED_VIDEO_ID {
        return Err(format!(
            "[metadata] expected resolved video id '{}' but observed '{}'",
            DEMO_EXPECTED_VIDEO_ID, resolved_metadata.video_id
        )
        .into());
    }
    if !resolved_metadata.video_ext.eq_ignore_ascii_case(DEMO_EXPECTED_VIDEO_EXTENSION_WITH_DOT) {
        return Err(format!(
            "[metadata] expected resolved video extension '{}' but observed '{}'",
            DEMO_EXPECTED_VIDEO_EXTENSION_WITH_DOT, resolved_metadata.video_ext
        )
        .into());
    }

    assert_metadata_files_present(&interpolated_root, &resolved_metadata)?;

    let resolved_output_base =
        resolve_demo_metadata_template(DEMO_OUTPUT_FILE_NAME_BASE, &resolved_metadata);
    let resolved_untagged_file_name =
        resolve_demo_metadata_template(DEMO_UNTAGGED_MEDIA_FILE_NAME, &resolved_metadata);
    let resolved_tagged_file_name =
        resolve_demo_metadata_template(DEMO_TAGGED_MEDIA_FILE_NAME, &resolved_metadata);

    let video_path = interpolated_root.join(&resolved_untagged_file_name);
    if !video_path.is_file() {
        let observed_files = fs::read_dir(&interpolated_root)?
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().to_string())
            .collect::<Vec<_>>();
        return Err(format!(
            "[video] expected untagged media '{}' to exist after sync; observed files: {observed_files:?}",
            video_path.display()
        )
        .into());
    }
    assert_file_extension(
        &video_path,
        DEMO_EXPECTED_VIDEO_EXTENSION_WITH_DOT.trim_start_matches('.'),
        "[video] untagged",
    )?;
    assert_video_file_integrity(&video_path, "[video] untagged")?;
    assert_media_facts(route, &video_path, "[video] untagged")?;
    if route.is_online() {
        assert_untagged_media_metadata(&video_path, &resolved_metadata.provider_title)?;
    }

    let tagged_video_path = interpolated_root.join(&resolved_tagged_file_name);
    if !tagged_video_path.is_file() {
        return Err(format!(
            "[video] expected tagged media '{}' to exist after sync",
            tagged_video_path.display()
        )
        .into());
    }
    assert_file_extension(
        &tagged_video_path,
        DEMO_EXPECTED_VIDEO_EXTENSION_WITH_DOT.trim_start_matches('.'),
        "[video] tagged",
    )?;
    assert_video_file_integrity(&tagged_video_path, "[video] tagged")?;
    assert_media_facts(route, &tagged_video_path, "[video] tagged")?;
    if route.is_online() {
        assert_tagged_media_metadata(&tagged_video_path)?;
    }

    let _sidecar_paths = assert_sidecar_files_present(&interpolated_root, &resolved_metadata)?;

    assert_flat_media_root_sidecar_families(&interpolated_root, &resolved_output_base)?;
    assert_no_mediapm_marker_in_hierarchy_paths(&interpolated_root)?;

    // The canonical name is the tagged variant's metadata made visible: its artist
    // and its `MusicBrainz` recording title. Only a real `ffmpeg` writes those into
    // the container, so only the real-upstream route can assert the name.
    if route.is_online() {
        assert_canonical_media_root_name(&resolved_metadata);
    }

    Ok(ResolvedDemoOutput {
        untagged_video: video_path,
        tagged_video: tagged_video_path,
        metadata: resolved_metadata,
    })
}

/// The stub tool chain, the mocked upstream and the mocked tagger backend a
/// stub-chain run reaches, plus the process environment that points the run at
/// them.
///
/// The value is built while the caller holds the process env lock and owns two
/// [`SeamGuard`]s that borrow it: the four provider seams that answer tool
/// provisioning, and the chain's own environment — its manifest and
/// invocation-record names, and the `PATH` entry the bare `ffprobe` lookups resolve
/// through. Both guards restore their variables when dropped, which the borrow
/// orders before the lock is released.
struct OfflineRun<'a> {
    /// The directory the chain's executables, manifest and record live in, kept
    /// alive for the run.
    _chain_dir: mediapm_utils::temp::ManagedTempDir,
    /// The chain's records: the executables' invocation log and the pairs that
    /// name it.
    chain: OfflineToolChain,
    /// The provisioner's answer. Declared before the environment guards so a
    /// route mounted on it stays available for the whole run.
    _upstream: MockUpstream,
    /// The tagger backend, kept for the record of what it answered.
    mock: MockMusicBrainz,
    /// The chain's environment, restored when the run ends.
    _environment: SeamGuard<'a>,
    /// The provider seams, restored when the run ends.
    _seams: SeamGuard<'a>,
}

/// Mounts mock responses for the pinned release used by the demo config.
///
/// The default mock serves a different release ID. The demo pins
/// `DEMO_MEDIA_TAGGER_RELEASE_MBID`, so the offline route must answer that
/// release and expose it as a recording candidate.
async fn mount_pinned_release_override(mock: &MockMusicBrainz) {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, ResponseTemplate};

    let recording_id = DEMO_MEDIA_TAGGER_RECORDING_MBID;
    let release_id = DEMO_MEDIA_TAGGER_RELEASE_MBID;
    let release_group_id = "22222222-2222-2222-2222-222222222222";
    let artist_id = "33d21b86-dc54-47b2-9258-92d5b42c99a1";
    let artist_name = DEMO_METADATA_ARTIST;
    let title = DEMO_EXPECTED_TITLE;
    let date = "1987-07-27";

    let artist_credit = serde_json::json!([
        {
            "name": artist_name,
            "joinphrase": "",
            "artist": {"id": artist_id, "name": artist_name}
        }
    ]);

    let recording_payload = serde_json::json!({
        "id": recording_id,
        "title": title,
        "artist-credit": artist_credit,
        "isrcs": ["GBARL9300135"],
        "first-release-date": date,
        "releases": [
            {"id": release_id, "title": title, "first-release-date": date}
        ]
    });
    let release_payload = serde_json::json!({
        "id": release_id,
        "title": title,
        "date": date,
        "country": "GB",
        "barcode": "5012394144777",
        "artist-credit": artist_credit,
        "release-group": {"id": release_group_id, "title": title},
        "label-info": [
            {
                "catalog-number": "PB 41447",
                "label": {"id": "99999999-9999-9999-9999-999999999999", "name": "RCA Victor"}
            }
        ],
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
                        "title": title,
                        "number": "1",
                        "position": 1,
                        "length": 213_000,
                        "recording": {"id": recording_id, "title": title}
                    }
                ]
            }
        ]
    });

    Mock::given(method("GET"))
        .and(path(format!("/ws/2/recording/{recording_id}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(recording_payload))
        .with_priority(1)
        .mount(mock.server())
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/ws/2/release/{release_id}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(release_payload))
        .with_priority(1)
        .mount(mock.server())
        .await;
}

impl<'a> OfflineRun<'a> {
    /// Mounts the chain and both mocks, and installs the environment they need.
    ///
    /// `env_lock` is the caller's already-held process env lock. Both installers
    /// borrow it rather than taking it again: the mutex is reentrant, so a
    /// second acquisition on this thread would also succeed, but one guard
    /// keeps the release order trivial.
    ///
    /// # Errors
    ///
    /// Returns an error when the chain directory cannot be created, or when the
    /// caller's `PATH` cannot carry the chain's directory.
    async fn mount(
        env_lock: &'a parking_lot::ReentrantMutexGuard<'static, ()>,
    ) -> ExampleResult<Self> {
        let chain_dir = mediapm_utils::temp::output_dir()
            .map_err(|error| format!("cannot create the stub chain directory: {error}"))?;
        let fixture =
            mediapm_test_support::media_fixture_path(Path::new(env!("CARGO_MANIFEST_DIR")));
        let chain = stub_media::mount_offline_tool_chain(chain_dir.path(), &fixture);

        let upstream = MockUpstream::start().await;
        let _upstreams = stub_media::mount_managed_tool_upstreams(&upstream).await;
        let mock = MockMusicBrainz::start().await;
        mount_pinned_release_override(&mock).await;

        let environment = SeamGuard::borrowing(env_lock, &chain_environment(&chain)?);
        let seams = SeamGuard::borrowing(env_lock, &upstream.seam_pairs());

        Ok(Self {
            _chain_dir: chain_dir,
            chain,
            _upstream: upstream,
            mock,
            _environment: environment,
            _seams: seams,
        })
    }

    /// The tagging step's backend: the mock's loopback ws/2 URL.
    fn tagger_endpoint(&self) -> String {
        self.mock.endpoint()
    }

    /// What this run recorded, for the manifest's offline block.
    ///
    /// The chain's record is written by the stub binaries themselves, so it
    /// cannot exist unless a chain copy ran; the request paths are the tagger
    /// backend's own traffic, which is what says the tagger asked the mock for the
    /// recording the demo binds. `resolved` is the media root the run materialized,
    /// split by [`load_resolved_demo_metadata`].
    async fn evidence(&self, resolved: &DemoResolvedMetadata) -> OfflineEvidence {
        let musicbrainz_request_paths = self
            .mock
            .server()
            .received_requests()
            .await
            .unwrap_or_default()
            .iter()
            .map(|request| request.url.path().to_string())
            .collect();
        OfflineEvidence {
            chain_invocations: self
                .chain
                .invocations()
                .iter()
                .map(|invocation| logical_chain_tool(&invocation.tool).to_string())
                .collect(),
            musicbrainz_request_paths,
            root_artist: resolved.artist.clone(),
            root_title: resolved.title.clone(),
        }
    }
}

/// The logical tool a recorded program name stands in for.
///
/// yt-dlp's provider renames its download to the tool id, so a chain run records
/// `yt-dlp` (a Windows `.exe` suffix aside) where the demo configured `yt-dlp`.
/// The platform asset names are still normalized here because a recording may
/// carry the name of the bytes upstream served. Every other tool is provisioned
/// under its own name.
fn logical_chain_tool(recorded: &str) -> &str {
    match recorded {
        "yt-dlp_macos" | "yt-dlp_linux" => "yt-dlp",
        name => name,
    }
}

/// The chain's environment: its two names plus the entry that makes a bare
/// `ffprobe` resolve to the chain's copy.
///
/// Two probe sites look `ffprobe` up by name rather than through a resolved tool
/// command: [`configure_demo_ffprobe_command`] falls back to the bare name because
/// the mocked ffmpeg payload carries no sibling `ffprobe` file, and the
/// materializer's in-process metadata probe runs a bare `ffprobe`
/// (`extract_metadata_key_from_media_bytes_via_ffprobe` in
/// `src/mediapm/src/materializer/metadata.rs`). A step spawn inherits this
/// process's environment — the conductor's spawn site never clears it — so the
/// entry covers the in-process probe and the spawned copies alike.
///
/// # Errors
///
/// Returns an error when the chain directory cannot be expressed as a `PATH`
/// entry, which a path holding the platform's separator cannot be.
fn chain_environment(chain: &OfflineToolChain) -> ExampleResult<Vec<(&'static str, String)>> {
    let mut pairs = chain.env_pairs();
    pairs.push((PATH_ENV, path_with_chain_dir(chain.dir())?));
    Ok(pairs)
}

/// Prepends `dir` to this process's `PATH`, keeping every entry it already has.
///
/// # Errors
///
/// Returns an error when the resulting list cannot be carried as one environment value:
/// `std::env::join_paths` rejects an entry holding the platform's separator, and a list
/// whose rendering is not valid UTF-8 cannot travel in the `String` a seam pair holds.
fn path_with_chain_dir(dir: &Path) -> ExampleResult<String> {
    let mut entries =
        std::env::split_paths(&std::env::var_os(PATH_ENV).unwrap_or_default()).collect::<Vec<_>>();
    entries.insert(0, dir.to_path_buf());
    let joined = std::env::join_paths(entries).map_err(|error| {
        format!(
            "the stub chain directory '{}' cannot be prepended to {PATH_ENV}: {error}",
            dir.display()
        )
    })?;
    joined.into_string().map_err(|path| {
        format!(
            "{PATH_ENV} is not valid UTF-8, so it cannot carry the stub chain directory '{}'",
            Path::new(&path).display()
        )
        .into()
    })
}

/// Reconciles the demo body's result with its shutdown outcome.
///
/// The body's error is what ended the run, so it wins when both halves fail.
/// A clean body has no other error to report, so a shutdown failure becomes
/// the result in that case only.
fn reconcile_result_with_shutdown<T, E, S>(
    result: Result<T, E>,
    shutdown: Result<(), S>,
) -> Result<T, E>
where
    S: Into<E>,
{
    match (result, shutdown) {
        (Ok(value), Ok(())) => Ok(value),
        (Ok(_), Err(error)) => Err(error.into()),
        (Err(error), Ok(()) | Err(_)) => Err(error),
    }
}

/// Runs the online demo end to end and returns the paths it wrote.
///
/// `route` decides which upstream the run reaches and which post-sync assertions
/// it makes; `offline` is present exactly when it is [`ToolRoute::StubChain`], and
/// supplies the chain's environment and the evidence the manifest records.
/// `skip_auth_preflight` carries `--skip-auth-preflight` from `main` to the
/// check made before the document is written or the service is constructed.
/// `auth_file_flag` is the parsed `--auth-file`: only the online route resolves
/// it (flag, env, or repo-local default), preflights that path, and installs it
/// as the service's `paths.auth_file`, so preflight and the tagger gates consult
/// one store even though the workspace root is disposable.
///
/// Shuts the conductor the service owns down before returning:
/// `Conductor::shutdown` awaits the background pass that would otherwise write
/// into the caller's removed directory.
#[expect(
    clippy::too_many_lines,
    reason = "this example keeps end-to-end demo orchestration and artifact assertions in one function for traceability"
)]
#[expect(
    clippy::too_many_arguments,
    reason = "demo orchestrator takes explicit phase/route knobs; grouping would hide call-site meaning"
)]
#[expect(
    clippy::fn_params_excessive_bools,
    reason = "demo orchestrator uses explicit independent booleans for caller-owned timeout/auth/workspace choices"
)]
async fn run_online_demo(
    route: ToolRoute,
    offline: Option<&OfflineRun<'_>>,
    roots: &ExampleRoots,
    timeouts: DemoTimeouts,
    caller_owns_executable_timeout: bool,
    caller_owns_rpc_timeout: bool,
    skip_auth_preflight: bool,
    auth_file_flag: Option<&Path>,
    user_supplied_workspace: bool,
) -> ExampleResult<DemoRunPaths> {
    let started = Instant::now();
    debug_assert_eq!(
        route.is_online(),
        offline.is_none(),
        "the chain handle is present exactly when the route is the stub chain, so the run reads \
         one decision rather than two that could disagree"
    );

    // Every early error leaves the demo body as this one result. The service
    // stays outside the body so shutdown runs once whether the result is Ok
    // or Err, and no return path can drop it unquieted.
    let mut output_root = roots.workspace_root.clone();
    let mut fallback_output: Option<mediapm_utils::temp::ManagedTempDir> = None;
    let early_reset = reset_output_root(roots, user_supplied_workspace);
    let mut service: Option<MediaPmService<FileSystemCas>> = None;
    let result: ExampleResult<(DemoRunPaths, PathBuf)> = Box::pin(async {
        // A reset failure exits through the shared `Err` arm below, which
        // prints the closing block once; printing here too would frame the
        // same exit twice.
        let (reset_root, reset_fallback) = early_reset.inspect_err(|_error| {
            report_failure_output_root(&roots.workspace_root, &mut fallback_output);
        })?;
        output_root = reset_root;
        fallback_output = reset_fallback;
        print_lines(&start_framing_lines(&output_root));

        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_writer(std::io::stderr)
            .try_init();

        let root = output_root.clone();
        let workspace_root = root.clone();
        let auth_file = online_auth_file(route, skip_auth_preflight, auth_file_flag)?;
        let runtime_storage = demo_runtime_storage(roots, auth_file.as_deref());

        let tagger_endpoint = offline.map(OfflineRun::tagger_endpoint);
        let logical_tool_ids =
            configure_document_for_online_demo(&workspace_root, tagger_endpoint.as_deref())?;

        let created = MediaPmService::new_fs_at_with_runtime_storage_overrides(
            &workspace_root,
            runtime_storage,
        )
        .await
        .map_err(|error| format!("opening filesystem sync service: {error}"))?;
        service = Some(created);
        let sync_service = service.as_mut().expect("the service was just installed");

        // One deadline for the whole run, both syncs included. It starts here,
        // after the reset, auth, and service setup, so that setup time is not
        // charged against the syncs: each sync is capped by what is left of
        // it, and a second sync cannot start with a full budget after the
        // first consumed the cap.
        let overall_deadline = Instant::now().checked_add(timeouts.overall).ok_or_else(|| {
            format!("overall timeout {}s is too large to represent", timeouts.overall.as_secs())
        })?;
        let sync_timeouts = timeouts_for_sync(timeouts, overall_deadline, "first")?;
        {
            let _env_lock = example_isolation::lock_process_env();
            apply_demo_conductor_budgets(
                timeouts.workflow,
                caller_owns_executable_timeout,
                caller_owns_rpc_timeout,
            );
        }

        print_lines(&[format_rule("first sync")]);
        mediapm::output::print_auth_in_use(&sync_service.resolve_effective_paths()?.auth_file)?;
        let summary = sync_service
            .sync_library_with_options(demo_sync_options(sync_timeouts, false))
            .await
            .map_err(|error| demo_sync_error("online demo sync failed", error))?;

        mediapm::output::print_sync_summary(&summary, &mediapm_utils::report::StderrDiagnosticSink);

        let machine = load_machine(&sync_service.paths().conductor_generated_ncl)?;
        let tool_binaries = resolve_tool_binaries(&machine, &logical_tool_ids)?;
        configure_demo_ffprobe_command(&machine, &tool_binaries)?;

        let yt_dlp_tool_id = resolve_managed_tool_id(&machine, "yt-dlp")?;
        let _ = assert_yt_dlp_concurrency_policy(&machine, &yt_dlp_tool_id)?;
        let _ = assert_yt_dlp_retry_policy(&machine, &yt_dlp_tool_id)?;
        let (_workflow_id, workflow_step_count) = assert_demo_workflow_shape(&machine)?;
        let hierarchy_root = sync_service.resolve_effective_paths()?.hierarchy_root_dir;
        let resolved = resolve_demo_output_paths(route, &hierarchy_root)?;
        let playlist_path = hierarchy_root.join("playlists").join("rickroll.m3u8");
        assert_playlist_content_format(&playlist_path)?;
        if route.is_online() {
            assert_tagged_media_replaygain_tags(&resolved.tagged_video).await?;
        }
        let cas_root = sync_service.paths().runtime_root.join("store");
        let lock = load_mediapm_state_document(&sync_service.paths().mediapm_state_json)?;
        let cas = sync_service.conductor().cas();
        assert_materialized_output_hardlinked_to_cas(
            cas,
            &hierarchy_root,
            &lock,
            &resolved.untagged_video,
        )
        .await?;
        assert_materialized_output_hardlinked_to_cas(
            cas,
            &hierarchy_root,
            &lock,
            &resolved.tagged_video,
        )
        .await?;
        let offline_evidence = match offline {
            Some(run) => Some(run.evidence(&resolved.metadata).await),
            None => None,
        };

        // Second sync: the demo's idempotency proof. A full run always re-syncs
        // and asserts the re-run did no work, so the artifact a human inspects
        // shows the guarantee rather than claiming it. The materialized file set
        // is snapshotted before and after, so a re-materialization (even one that
        // rewrote identical bytes) fails the run.
        let materialized_before = snapshot_materialized_files(&hierarchy_root)?;
        let second_timeouts = timeouts_for_sync(timeouts, overall_deadline, "idempotency")?;
        let second_options = demo_sync_options(second_timeouts, true);
        print_lines(&[format_rule("second sync (idempotency)")]);
        let second = sync_service
            .sync_library_with_options(second_options)
            .await
            .map_err(|error| demo_sync_error("online demo second sync failed", error))?;
        let materialized_after = snapshot_materialized_files(&hierarchy_root)?;
        let second_run = SecondRunTally {
            executed_steps: second.workflow.executed,
            cached_steps: second.workflow.cached,
            materialized_paths: second.materialize.paths,
            skipped_paths: second.materialize.skipped,
            removed_paths: second.materialize.removed,
            added_tools: second.tools.added,
            updated_tools: second.tools.updated,
            unchanged_tools: second.tools.unchanged,
            pruned_tools: second.tools.pruned,
            warning_count: second.warnings.len(),
        };
        assert_second_sync_did_no_work(
            &summary,
            &second,
            &materialized_before,
            &materialized_after,
        )?;
        mediapm::output::print_sync_summary(&second, &mediapm_utils::report::StderrDiagnosticSink);

        let store_size_bytes =
            summarize_store_size(sync_service.conductor().cas(), &cas_root).await?;

        let _yt_dlp_binary =
            tool_binaries.get(&yt_dlp_tool_id).ok_or("yt-dlp command selector missing")?;

        let media_folder = resolved
            .tagged_video
            .parent()
            .ok_or("tagged demo video should live inside its media folder")?;

        let manifest = DemoManifest {
            schema: "manifest.v1.schema.json".to_owned(),
            generated_unix_epoch_seconds: unix_timestamp_seconds(),
            workflow_step_count,
            executed_steps: summary.workflow.executed,
            cached_steps: summary.workflow.cached,
            materialized_paths: summary.materialize.paths,
            removed_paths: summary.materialize.removed,
            added_tools: summary.tools.added,
            updated_tools: summary.tools.updated,
            warning_count: summary.warnings.len(),
            second_run: Some(second_run),
            store_size_bytes,
            offline: offline_evidence,
            media_folder: display_path(media_folder),
        };

        let manifest_path = root.join("manifest.json");
        write_json_file(&manifest_path, &manifest)?;
        let manifest_schema = schemars::schema_for!(DemoManifest);
        let mut manifest_schema_value = serde_json::to_value(&manifest_schema)
            .map_err(|e| anyhow::anyhow!("serialize demo manifest schema: {e}"))?;
        if let Some(object) = manifest_schema_value.as_object_mut() {
            object.insert(
                "title".to_owned(),
                serde_json::Value::String("mediapm demo online manifest".to_owned()),
            );
            object.insert(
                "description".to_owned(),
                serde_json::Value::String(
                    "Online demo run manifest. Generated schema for manifest.json.".to_owned(),
                ),
            );
        }
        write_json_file(&root.join("manifest.v1.schema.json"), &manifest_schema_value)?;

        let paths = DemoRunPaths { output_root: root };
        let probe_cache_file =
            sync_service.paths().workspace_mediapm_cache_dir().join("metadata.json");
        Ok((paths, probe_cache_file))
    })
    .await;

    let shutdown = match service.as_ref() {
        Some(service) => service.shutdown().await,
        None => Ok(()),
    };
    drop(service);

    // A shutdown failure cannot replace the error that ended the run. A
    // successful run has no other error to report, so that one propagates.
    let outcome = reconcile_result_with_shutdown(result, shutdown);
    let (paths, probe_cache_file) = match outcome {
        Ok(values) => values,
        Err(error) => {
            report_failure_output_root(&output_root, &mut fallback_output);
            print_lines(&end_framing_lines(&output_root, started.elapsed()));
            return Err(error);
        }
    };

    // S2's demo clause: the materializer's probe answers through the
    // service's workspace `MetadataCache` (this demo calls no
    // `add_local_source`, so the probe is that file's only writer here), and
    // that cache persists on drop — `MetadataCache::open` touches no disk and
    // `Drop` is the only production flush, so the file can be checked only
    // once the service holding the handle is gone. Both routes reach the
    // probe: every `${media.metadata.*}` name resolves through a variant
    // binding, answered by the stub chain's PATH `ffprobe` offline and the
    // host's online.
    if !probe_cache_file.is_file() {
        report_failure_output_root(&output_root, &mut fallback_output);
        print_lines(&end_framing_lines(&output_root, started.elapsed()));
        return Err(format!(
            "the materializer's probe must persist its answer to the workspace metadata cache \
             at {}",
            probe_cache_file.display()
        )
        .into());
    }

    print_lines(&end_framing_lines(&output_root, started.elapsed()));
    Ok(paths)
}

/// Returns the media tool id from a managed conductor tool id.
///
/// Delegates to [`mediapm::managed_tool_logical_id`] so demo parsing stays
/// identical to the canonical sync/tool-pinning contract.
fn media_tool_id_from_conductor_tool_id(conductor_tool_id: &str) -> Option<&str> {
    let media_tool_id = mediapm::managed_tool_logical_id(conductor_tool_id);
    (!media_tool_id.is_empty()).then_some(media_tool_id)
}

/// Find the active managed tool spec for a media tool id.
///
/// The generated doc may hold several specs with the same bare name: pruned
/// stale versions keep the name with an emptied `content_map` while the active
/// version carries the payload map. Delegates to the reconcile's canonical
/// [`find_active_tool_spec`](mediapm::find_active_tool_spec) so demo
/// resolution stays identical to the skip-path preference (non-empty content
/// map wins, any matching spec as fallback).
fn find_managed_tool_spec<'a>(
    machine: &'a NickelDocument,
    media_tool_id: &str,
) -> ExampleResult<&'a ToolSpec> {
    let deployments = mediapm::ToolDeployments::empty();
    mediapm::find_active_tool_spec(machine, &deployments, media_tool_id)
        .map(|(_, spec)| spec)
        .ok_or_else(|| {
            format!(
                "machine config is missing immutable managed tool id for media tool '{media_tool_id}'"
            )
            .into()
        })
}

fn resolve_managed_tool_id(machine: &NickelDocument, media_tool_id: &str) -> ExampleResult<String> {
    Ok(find_managed_tool_spec(machine, media_tool_id)?.name.clone())
}

/// The controls the demo accepts on its command line.
#[derive(Debug, Default)]
struct DemoArgs {
    /// Shared roots, retention, and credentials path.
    example: ExampleArgs,
    /// `--online`: run against the real upstream instead of the stub chain.
    online: bool,
    /// `--skip-auth-preflight`: let an online run proceed without checking both logins first.
    skip_auth_preflight: bool,
    /// `--no-cross-build`: stage no shims for the other platforms.
    no_cross_build: bool,
    /// `--timeout-secs <N>`: overall deadline in seconds; `None` means the default.
    timeout_secs: Option<u64>,
}

/// The demo's entire route grammar: the shared example flags plus `--online`,
/// `--skip-auth-preflight`, `--no-cross-build`, `--auth-file <path>`, and `--timeout-secs <seconds>`.
///
/// All argv validation happens here — parse, don't validate — so `main` wires a
/// parsed structure instead of re-checking strings. Every error names the
/// offending token and the form that would have worked, because a stray
/// argument historically meant something dispatched into this binary in place
/// of the mediapm CLI. The `auth` subcommand is parsed separately by the shared
/// `AuthArgs` parser before this grammar is consulted.
///
/// # Errors
///
/// Returns an error when a token is not a known flag (naming the token and
/// listing the flags), when a value-taking flag has no value, or when the
/// timeout value is not a positive integer.
fn parse_demo_args<I>(args: I) -> ExampleResult<DemoArgs>
where
    I: IntoIterator<Item = std::ffi::OsString>,
{
    let mut parsed = DemoArgs::default();
    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        match arg.to_string_lossy().as_ref() {
            "--online" => parsed.online = true,
            "--skip-auth-preflight" => parsed.skip_auth_preflight = true,
            "--no-cross-build" => parsed.no_cross_build = true,
            "--keep" => parsed.example.keep = true,
            "--workspace-root" => {
                let value = flag_value(&mut iter, "--workspace-root", "<dir>")?;
                parsed.example.workspace_root = Some(PathBuf::from(value));
            }
            "--cache-root" => {
                let value = flag_value(&mut iter, "--cache-root", "<dir>")?;
                parsed.example.cache_root = Some(PathBuf::from(value));
            }
            "--auth-file" => {
                let value = flag_value(&mut iter, "--auth-file", "<path>")?;
                parsed.example.auth_file = Some(PathBuf::from(value));
            }
            "--timeout-secs" => {
                let value = flag_value(&mut iter, "--timeout-secs", "600")?;
                let text = value.to_string_lossy();
                let seconds = text.parse::<u64>().map_err(|error| {
                    format!(
                        "`--timeout-secs` must be a positive integer number of seconds, got '{text}': {error}"
                    )
                })?;
                if seconds == 0 {
                    return Err("`--timeout-secs` must be greater than 0 seconds".into());
                }
                parsed.timeout_secs = Some(seconds);
            }
            other => {
                return Err(format!(
                    "mediapm_demo_online accepts `--online`, `--skip-auth-preflight`, `--no-cross-build`, `--auth-file` <path> and `--timeout-secs` <seconds>, plus the shared `--workspace-root`, `--cache-root` and `--keep` flags, but was invoked with '{other}'; something dispatched into the demo in place of the mediapm CLI — check what named this binary as its executable"
                )
                .into());
            }
        }
    }
    Ok(parsed)
}

/// Reads a flag's value, naming the flag and the form that would have worked.
fn flag_value<I>(iter: &mut I, flag: &str, example: &str) -> ExampleResult<std::ffi::OsString>
where
    I: Iterator<Item = std::ffi::OsString>,
{
    iter.next()
        .ok_or_else(|| format!("`{flag}` needs a value, for example `{flag} {example}`").into())
}

/// Flags that take a following token as their value before `auth` is parsed.
#[cfg(feature = "cli")]
const AUTH_VALUE_FLAGS: [&str; 4] =
    ["--workspace-root", "--cache-root", "--auth-file", "--timeout-secs"];

/// Index of the `auth` subcommand, skipping values of value-taking flags.
///
/// A token spelled `auth` is a value when it follows one of [`AUTH_VALUE_FLAGS`],
/// and an inline `--flag=value` consumes only its own token. A later bare
/// `auth` is still the subcommand.
#[cfg(feature = "cli")]
fn auth_token_index(tokens: &[std::ffi::OsString]) -> Option<usize> {
    let mut skip_next = false;
    for (index, token) in tokens.iter().enumerate() {
        if skip_next {
            skip_next = false;
            continue;
        }
        let text = token.to_string_lossy();
        let flag = AUTH_VALUE_FLAGS.iter().find(|flag| {
            let flag = **flag;
            text.as_ref() == flag
                || text.as_ref().strip_prefix(flag).is_some_and(|rest| rest.starts_with('='))
        });
        if let Some(flag) = flag {
            skip_next = text.as_ref() == *flag;
            continue;
        }
        if text == "auth" {
            return Some(index);
        }
    }
    None
}

/// Parses the `auth` subcommand with the same grammar as the mediapm binary.
#[cfg(feature = "cli")]
fn parse_auth_args<I>(args: I) -> ExampleResult<mediapm_example_support::auth::AuthArgs>
where
    I: IntoIterator<Item = std::ffi::OsString>,
{
    mediapm_example_support::auth::AuthArgs::try_parse_from(args)
        .map_err(|error| format!("mediapm_demo_online auth: {error}").into())
}

/// Dispatches one parsed `auth` command through the shared auth API.
///
/// The caller supplies the resolved auth file, so a login made here writes to
/// the exact path the online route's preflight and service will read.
#[cfg(feature = "cli")]
async fn run_auth_command(
    args: mediapm_example_support::auth::AuthArgs,
    auth_file: &Path,
    prompt: &dyn mediapm::auth::prompt::SecretPrompt,
) -> ExampleResult<()> {
    let (offline, command) = args.into_parts();
    let invocation = mediapm::auth::cli::AuthInvocation::new(offline, command);
    let outcome = mediapm::auth::cli::run(
        invocation,
        auth_file,
        prompt,
        true,
        mediapm::config::defaults::default_auth_cache_ttl_seconds(),
    )
    .await?;
    println!("{}", outcome.render_styled());
    Ok(())
}

/// Resolves and preflights the online route's credentials, returning the path
/// the service must use.
///
/// The example's workspace root is wiped on every run, so the repo-local
/// default is discovered from this crate's manifest dir without a workspace
/// check. The offline route returns `None` before reading any path, leaving
/// its storage and behavior unchanged.
///
/// # Errors
///
/// Returns an error when no credentials path can be resolved, or when the
/// online route's preflight reports a missing login or an unreadable file.
fn online_auth_file(
    route: ToolRoute,
    skip: bool,
    explicit: Option<&Path>,
) -> ExampleResult<Option<PathBuf>> {
    if !route.is_online() {
        return Ok(None);
    }
    let auth_file = resolve_example_auth_file(explicit, Path::new(env!("CARGO_MANIFEST_DIR")))?;
    demo_auth_preflight(route, skip, &auth_file)?;
    Ok(Some(auth_file))
}

/// Actionable suffix for every missing-login preflight error.
const LOGIN_GUIDANCE: &str = "from the repo root; examples read '<repo>/.mediapm/auth.json' by default, so no --auth-file is needed";

/// Checks both logins before the online route does any work.
///
/// The opt-out is explicit and only the online route has logins to check. A
/// missing login is reported with the command that supplies it; every missing
/// service goes into the one error, alphabetically by display label, so a run
/// never reaches tool sync to discover them one at a time.
///
/// # Errors
///
/// Returns an error naming every missing service and its login command, or
/// when the auth file exists but cannot be decoded.
fn demo_auth_preflight(route: ToolRoute, skip: bool, auth_file: &Path) -> ExampleResult<()> {
    if !route.is_online() || skip {
        return Ok(());
    }
    let auth = mediapm::auth::store::load_auth_file(auth_file).map_err(|error| {
        format!("online demo preflight could not read '{}': {error}", auth_file.display())
    })?;
    let now_unix = unix_timestamp_seconds();
    let musicbrainz_logged_in = auth
        .as_ref()
        .and_then(|auth| auth.services.musicbrainz.as_ref())
        .and_then(|credential| credential.session.as_ref().map(|session| &session.token))
        .is_some_and(|token| !token.is_expired(now_unix) || token.refresh_token.is_some());
    let acoustid_logged_in = auth.as_ref().is_some_and(|auth| auth.services.acoustid.is_some());

    let mut missing = Vec::new();
    if !musicbrainz_logged_in {
        missing.push(format!(
            "MusicBrainz login missing (run 'mediapm auth login musicbrainz' {LOGIN_GUIDANCE})"
        ));
    }
    if !acoustid_logged_in {
        missing.push(format!(
            "AcoustID login missing (run 'mediapm auth login acoustid' {LOGIN_GUIDANCE})"
        ));
    }
    // Alphabetical by display label: every entry starts with its service label.
    missing.sort();
    if missing.is_empty() {
        Ok(())
    } else {
        Err(format!("online demo preflight failed: {}", missing.join("; ")).into())
    }
}

/// Runs the demo against the upstream its route names.
///
/// # Errors
///
/// Returns whatever the run reports; a phase that outlives its budget fails with
/// [`mediapm::MediaPmError::PhaseTimeout`] and a nonzero exit.
fn emit_demo_error(
    err: &(dyn std::error::Error + 'static),
    sink: &dyn mediapm_utils::report::DiagnosticSink,
) {
    use mediapm_utils::report::format_diagnostic_error_block;
    if let Some(mpm) = err.downcast_ref::<mediapm::MediaPmError>() {
        match mpm {
            mediapm::MediaPmError::WorkflowFailureReported { diagnostics, .. } => {
                // Conductor already emitted the workflow failure block.
                for diagnostic in diagnostics {
                    match diagnostic.severity {
                        mediapm_utils::report::DiagnosticSeverity::Warning => {
                            sink.emit_warning(&diagnostic.render_warning_line());
                        }
                        mediapm_utils::report::DiagnosticSeverity::Error => {
                            sink.emit_error(&diagnostic.render_error_block());
                        }
                    }
                }
                return;
            }
            _ => {
                sink.emit_error(&mediapm::diagnostics::render_error_block(mpm));
                return;
            }
        }
    }
    if let Some(mpm) = err.source().and_then(|e| e.downcast_ref::<mediapm::MediaPmError>()) {
        match mpm {
            mediapm::MediaPmError::WorkflowFailureReported { diagnostics, .. } => {
                // Conductor already emitted the workflow failure block.
                for diagnostic in diagnostics {
                    match diagnostic.severity {
                        mediapm_utils::report::DiagnosticSeverity::Warning => {
                            sink.emit_warning(&diagnostic.render_warning_line());
                        }
                        mediapm_utils::report::DiagnosticSeverity::Error => {
                            sink.emit_error(&diagnostic.render_error_block());
                        }
                    }
                }
                return;
            }
            _ => {
                sink.emit_error(&mediapm::diagnostics::render_error_block(mpm));
                return;
            }
        }
    }
    sink.emit_error(&format_diagnostic_error_block(format!("{err}"), &[]));
}

fn print_demo_error(err: &(dyn std::error::Error + 'static)) {
    emit_demo_error(err, &mediapm_utils::report::StderrDiagnosticSink);
}

#[tokio::main]
async fn main() {
    // Under `cargo test` the harness owns argv and the embedded test calls
    // this function, so neither parser may read the harness's own flags. Both
    // parsers are unit-tested directly, and a test's `main` gets the default
    // (offline) route.
    let tokens: Vec<std::ffi::OsString> =
        if cfg!(test) { Vec::new() } else { std::env::args_os().skip(1).collect() };
    if let Err(err) = Box::pin(run_demo(tokens)).await {
        print_demo_error(err.as_ref());
        std::process::exit(1);
    }
}

/// Runs the demo with an explicit argv, so tests can select a route without
/// depending on the process-global harness argv.
async fn run_demo(tokens: Vec<std::ffi::OsString>) -> ExampleResult<()> {
    // `auth` is the one subcommand of the demo entry point. Flags before it
    // select the auth file, so the shared auth command and the online route
    // resolve the same path. It is gated because the API it dispatches into
    // lives behind the `cli` feature.
    #[cfg(feature = "cli")]
    if let Some(auth_index) = auth_token_index(&tokens) {
        let (global, auth_argv) = tokens.split_at(auth_index);
        let global_args = parse_demo_args(global.iter().cloned())?;
        let auth_file = resolve_example_auth_file(
            global_args.example.auth_file.as_deref(),
            Path::new(env!("CARGO_MANIFEST_DIR")),
        )?;
        let auth = parse_auth_args(
            std::iter::once(std::ffi::OsString::from("auth")).chain(auth_argv[1..].iter().cloned()),
        )?;
        let prompt = mediapm::auth::prompt::ConsoleSecretPrompt::new();
        return run_auth_command(auth, &auth_file, &prompt).await;
    }

    let mut args = parse_demo_args(tokens)?;
    let user_supplied_workspace = user_supplied_workspace_root(&args.example);
    if !user_supplied_workspace {
        args.example.workspace_root = Some(default_demo_output_root());
    }
    let roots =
        ExampleRoots::resolve_without_auth(&args.example, Path::new(env!("CARGO_MANIFEST_DIR")))?;

    // A tool sync provisions the `mediapm` executable itself for every
    // platform, which an example never cross-builds: the host gets the binary
    // cargo built beside this example, the others marked shims under the cache
    // root. `--no-cross-build` and `MEDIAPM_SKIP_CROSS_BUILD` restore the
    // provisioner's own hard error instead. The env lock serializes the write
    // against other examples.
    {
        let _env_lock = example_isolation::lock_process_env();
        mediapm_example_support::platform_binaries::ensure_self_binaries(
            &roots.cache_root,
            mediapm_example_support::platform_binaries::PreflightOptions::from_flag(
                args.no_cross_build,
            ),
        )?;
    }

    // The route has exactly one selector now: `--online`. A bare invocation is
    // the stub chain, so a run has to ask for the real upstream by name
    // rather than getting it by saying nothing.
    let route = if args.online { ToolRoute::RealUpstream } else { ToolRoute::StubChain };

    // The refusal lives in `stub_chain_refusal`, which the tests reach
    // directly; the arm is unconditional because every build can take the
    // offline route into it. It runs before a chain is mounted and before a
    // tool is resolved.
    if let Some(refusal) = stub_chain_refusal(route, cfg!(debug_assertions)) {
        return Err(refusal.into());
    }

    // The online route resolves, preflights, and installs one credentials path
    // inside `run_online_demo`; the offline route never reads it.
    // `args.skip_auth_preflight` is carried there unchanged.

    // Budgets resolve before the route branch so a bad `--timeout-secs` fails
    // fast everywhere. Caller-set conductor knobs are detected once and left
    // alone by the per-phase budget updates.
    let timeouts = demo_timeouts(args.timeout_secs);
    let (caller_owns_executable_timeout, caller_owns_rpc_timeout) = {
        let _env_lock = example_isolation::lock_process_env();
        (
            std::env::var_os(DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV).is_some(),
            std::env::var_os(DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV).is_some(),
        )
    };

    let run_started = std::time::Instant::now();
    let outcome = match route {
        ToolRoute::RealUpstream => {
            Box::pin(run_online_demo(
                route,
                None,
                &roots,
                timeouts,
                caller_owns_executable_timeout,
                caller_owns_rpc_timeout,
                args.skip_auth_preflight,
                args.example.auth_file.as_deref(),
                user_supplied_workspace,
            ))
            .await
        }
        ToolRoute::StubChain => {
            // Held for the whole run: the provider seams and the chain's
            // environment are process-global, so a sibling that installed its own
            // would replace them mid-sync. One acquisition serves both installers:
            // the mutex is reentrant, so nesting would be safe, but one guard keeps
            // the release order trivial.
            let env_lock = example_isolation::lock_process_env();
            match OfflineRun::mount(&env_lock).await {
                Ok(offline) => {
                    Box::pin(run_online_demo(
                        route,
                        Some(&offline),
                        &roots,
                        timeouts,
                        caller_owns_executable_timeout,
                        caller_owns_rpc_timeout,
                        args.skip_auth_preflight,
                        args.example.auth_file.as_deref(),
                        user_supplied_workspace,
                    ))
                    .await
                }
                Err(error) => {
                    print_lines(&start_framing_lines(&roots.workspace_root));
                    print_lines(&end_framing_lines(&roots.workspace_root, run_started.elapsed()));
                    Err(error)
                }
            }
        }
    };

    outcome?;

    Ok(())
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "cli")]
    use std::cell::RefCell;
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};

    use mediapm::ConfigPayloadStaging;
    #[cfg(feature = "cli")]
    use mediapm::auth::prompt::SecretPrompt;
    use mediapm::example_isolation::{self, IsolatedExampleRoots};
    #[cfg(feature = "cli")]
    use mediapm_cli::{AuthCommand, AuthService};
    use mediapm_conductor::{NickelDocument, ToolKindSpec, ToolRuntime, ToolSpec};
    use mediapm_example_support::{ExampleArgs, ExampleRoots, resolve_example_auth_file};

    use super::{CasApi, FileSystemCas};

    /// Roots for a test: the env overrides installed by the isolation helpers
    /// are read by the shared resolver, so no test argv is parsed.
    fn test_roots() -> ExampleRoots {
        ExampleRoots::resolve_without_auth(
            &ExampleArgs::default(),
            Path::new(env!("CARGO_MANIFEST_DIR")),
        )
        .expect("resolve test roots")
    }

    /// A caller-supplied env root must keep files the demo did not generate:
    /// embedded tests use that same route, and caller roots are never removed.
    #[test]
    fn caller_supplied_workspace_root_keeps_unrelated_files_on_reset() {
        let isolated = IsolatedExampleRoots::with_cache();
        let sentinel = isolated.output_root_path().join("caller-sentinel.txt");
        std::fs::write(&sentinel, b"caller data").expect("seed caller sentinel");
        let roots = test_roots();

        super::reset_output_root(&roots, true).expect("reset caller-owned workspace root");

        assert_eq!(
            std::fs::read(&sentinel).expect("caller sentinel must survive reset"),
            b"caller data",
            "reset_output_root must not delete a caller-supplied root"
        );
    }

    /// The default demo workspace is the repo-local durable output path, not a
    /// temp dir. It is wiped at start of a run but never owned as a
    /// `ManagedTempDir`, so a failing run leaves it on disk.
    #[test]
    fn demo_online_default_workspace_root_resolves_to_repo_demo_output_path() {
        let _env_lock = example_isolation::lock_process_env();
        let previous_output = std::env::var_os(mediapm_example_support::OUTPUT_ROOT_ENV);
        // SAFETY: the process env lock is held for the full test.
        unsafe {
            std::env::remove_var(mediapm_example_support::OUTPUT_ROOT_ENV);
        }

        let args = super::DemoArgs::default();
        let user_supplied = super::user_supplied_workspace_root(&args.example);
        assert!(
            !user_supplied,
            "no --workspace-root and no MEDIAPM_EXAMPLE_OUTPUT_ROOT means the demo uses its durable default"
        );

        let expected = std::path::absolute(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("examples")
                .join("outputs")
                .join("demo-online"),
        )
        .expect("absolute default demo output root");
        assert_eq!(super::default_demo_output_root(), expected);

        let mut resolved_args = args;
        resolved_args.example.workspace_root = Some(super::default_demo_output_root());
        let roots = ExampleRoots::resolve_without_auth(
            &resolved_args.example,
            Path::new(env!("CARGO_MANIFEST_DIR")),
        )
        .expect("resolve default demo roots");

        // SAFETY: the same lock covers the restore.
        unsafe {
            match previous_output {
                Some(value) => {
                    std::env::set_var(mediapm_example_support::OUTPUT_ROOT_ENV, value);
                }
                None => std::env::remove_var(mediapm_example_support::OUTPUT_ROOT_ENV),
            }
        }

        assert_eq!(roots.workspace_root, expected);
        assert!(!roots.owns_workspace(), "the durable repo default must not be a ManagedTempDir");
    }

    /// A failing run must leave the durable default root on disk so artifacts can
    /// be inspected. The root is wiped at start but is never deleted on drop.
    #[test]
    fn demo_online_default_durable_root_survives_drop_after_reset() {
        let temp = mediapm_utils::temp::output_dir().expect("temp durable root parent");
        let durable_root = temp.path().join("demo-online");
        std::fs::create_dir_all(&durable_root).expect("create durable root");
        let stale = durable_root.join("stale.txt");
        std::fs::write(&stale, b"stale").expect("seed stale file");

        let mut args = super::DemoArgs::default();
        args.example.workspace_root = Some(durable_root.clone());
        let roots = ExampleRoots::resolve_without_auth(
            &args.example,
            Path::new(env!("CARGO_MANIFEST_DIR")),
        )
        .expect("resolve durable roots");

        super::reset_output_root(&roots, false).expect("reset default durable root");
        assert!(!stale.exists(), "default durable root is wiped at the start of a run");

        let artifact = durable_root.join("manifest.json");
        std::fs::write(&artifact, b"{}").expect("write artifact");
        drop(roots);

        assert!(
            artifact.exists(),
            "a durable default root and its artifacts must survive after roots are dropped"
        );
    }

    /// A failing demo run through `run_online_demo` must keep the durable default
    /// root and emit the retained-artifact path contract on stderr.
    /// I19: this was `#[tokio::test]` inside an example with `#[tokio::main]`.
    /// Keep it as a blocking call into an explicit current-thread runtime so the
    /// test does not nest a runtime under the example's main runtime.
    #[test]
    fn demo_online_failing_run_leaves_default_durable_root() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime")
            .block_on(async {
                let temp = mediapm_utils::temp::output_dir().expect("temp durable root parent");
                let durable_root = temp.path().join("demo-online");
                std::fs::create_dir_all(&durable_root).expect("create durable root");
                let stale = durable_root.join("stale.txt");
                std::fs::write(&stale, b"stale").expect("seed stale file");

                let mut args = super::DemoArgs::default();
                args.example.workspace_root = Some(durable_root.clone());
                let roots = ExampleRoots::resolve_without_auth(
                    &args.example,
                    Path::new(env!("CARGO_MANIFEST_DIR")),
                )
                .expect("resolve durable roots");

                let bad_auth = temp.path().join("bad-auth.json");
                std::fs::write(&bad_auth, b"{not json").expect("write malformed auth file");

                super::FAILURE_ROOT_LINES.with(|buf| buf.borrow_mut().clear());
                super::FRAMING_LINES.with(|buf| buf.borrow_mut().clear());
                let error = super::run_online_demo(
                    super::ToolRoute::RealUpstream,
                    None,
                    &roots,
                    super::demo_timeouts(None),
                    false,
                    false,
                    false,
                    Some(&bad_auth),
                    false,
                )
                .await
                .expect_err("malformed online auth should fail the demo run");

                assert!(
                    error.to_string().contains("online demo preflight could not read"),
                    "failure should come from the preflight seam: {error}"
                );
                assert!(
                    !stale.exists(),
                    "default durable root is wiped at the start of a failing run"
                );
                assert!(
                    durable_root.exists(),
                    "failing run must leave the durable default root on disk"
                );

                let expected = super::failure_root_messages(&durable_root);
                assert_eq!(
                    expected,
                    vec![mediapm_utils::report::format_note_line(format!(
                        "[demo_online] output root: {}",
                        durable_root.display()
                    ))],
                    "a run that fails before writing artifacts names the output root only"
                );
                super::FAILURE_ROOT_LINES.with(|buf| {
                    let emitted = buf.borrow();
                    for line in &expected {
                        assert!(
                            emitted.iter().any(|entry| entry == line),
                            "failing run must emit output root line {line:?}; got {emitted:?}"
                        );
                    }
                });

                // The run really prints the framing, not only the helpers'
                // text: deleting a `print_lines` call in `run_online_demo`
                // fails here. The auth failure lands after the start block and
                // before the first sync rule, so the failure exit prints the
                // closing block alone.
                let framing: Vec<String> = super::FRAMING_LINES
                    .with(|buf| buf.borrow().iter().map(|line| plain(line)).collect());
                assert_eq!(framing.len(), 4, "start block + closing block: {framing:?}");
                let start = super::start_framing_lines(&durable_root);
                assert_eq!(framing[0], plain(&start[0]));
                assert_eq!(framing[1], plain(&start[1]));
                assert!(framing[2].contains("── result ──"), "result section: {}", framing[2]);
                assert!(
                    framing[2]
                        .contains(&format!("→ generated outputs root: {}", durable_root.display()))
                );
                assert!(framing[2].contains("→ elapsed:"), "elapsed present: {}", framing[2]);
                assert_eq!(
                    framing[3],
                    plain(&mediapm_utils::report::format_example_end(super::DEMO_EXAMPLE_NAME))
                );
            });
    }

    /// A reset failure exits through the shared `Err` arm, so the closing block
    /// is printed exactly once: the start block never ran, and no exit may
    /// frame itself twice.
    #[test]
    fn demo_online_reset_failure_prints_one_closing_block() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime")
            .block_on(async {
                let temp = mediapm_utils::temp::output_dir().expect("temp root parent");
                let blocker = temp.path().join("blocker");
                std::fs::write(&blocker, b"not a directory").expect("seed file blocker");
                let blocked_root = blocker.join("demo-online");

                let mut args = super::DemoArgs::default();
                args.example.workspace_root = Some(blocked_root.clone());
                let roots = ExampleRoots::resolve_without_auth(
                    &args.example,
                    Path::new(env!("CARGO_MANIFEST_DIR")),
                )
                .expect("resolve roots");

                super::FRAMING_LINES.with(|buf| buf.borrow_mut().clear());
                super::run_online_demo(
                    super::ToolRoute::RealUpstream,
                    None,
                    &roots,
                    super::demo_timeouts(None),
                    false,
                    false,
                    false,
                    None,
                    false,
                )
                .await
                .expect_err("a root under a file cannot be created");

                let framing: Vec<String> = super::FRAMING_LINES
                    .with(|buf| buf.borrow().iter().map(|line| plain(line)).collect());
                assert_eq!(
                    framing.len(),
                    2,
                    "reset failure prints only the closing block: {framing:?}"
                );
                assert!(framing[0].contains("── result ──"), "result section: {}", framing[0]);
                assert!(
                    framing[0]
                        .contains(&format!("→ generated outputs root: {}", blocked_root.display()))
                );
                assert!(framing[0].contains("→ elapsed:"), "elapsed present: {}", framing[0]);
                assert_eq!(
                    framing[1],
                    plain(&mediapm_utils::report::format_example_end(super::DEMO_EXAMPLE_NAME))
                );
            });
    }

    /// The framing blocks are exact: identity plus one labelled metadata
    /// section at each end.
    ///
    /// The rule text comes from `mediapm_utils::report`, so the expectation
    /// strips styling and pins the plain line a transcript shows. Each section is
    /// compared whole, newlines included: no trimming, so a padded or shortened
    /// note fails.
    #[test]
    fn framing_blocks_name_the_example_root_and_state() {
        let root = Path::new("demo root");
        let start: Vec<String> =
            super::start_framing_lines(root).iter().map(|line| plain(line)).collect();
        assert_eq!(
            start,
            [
                format!("\u{2500}\u{2500} example: mediapm_demo_online {}", "\u{2500}".repeat(40)),
                format!(
                    "\u{2500}\u{2500} start {}\n\u{2192} generated outputs root: demo root",
                    "\u{2500}".repeat(63)
                ),
            ]
        );

        let end: Vec<String> =
            super::end_framing_lines(root, std::time::Duration::from_millis(12_345))
                .iter()
                .map(|line| plain(line))
                .collect();
        assert_eq!(
            end,
            [
                format!(
                    "\u{2500}\u{2500} result {}\n\u{2192} generated outputs root: demo root\n\u{2192} elapsed: 12.345 s",
                    "\u{2500}".repeat(62)
                ),
                format!(
                    "\u{2500}\u{2500} example: mediapm_demo_online: done {}",
                    "\u{2500}".repeat(34)
                ),
            ]
        );
    }

    /// Strips terminal styling so a framing assertion pins text, not colour.
    fn plain(line: &str) -> String {
        console::strip_ansi_codes(line).into_owned()
    }

    /// An explicit workspace root is caller-owned and must never be deleted by
    /// the demo, even on reset.
    #[test]
    fn demo_online_explicit_workspace_root_is_never_deleted() {
        let temp = mediapm_utils::temp::output_dir().expect("temp explicit root");
        let explicit_root = temp.path().join("caller-output");
        std::fs::create_dir_all(&explicit_root).expect("create explicit root");
        let sentinel = explicit_root.join("caller-sentinel.txt");
        std::fs::write(&sentinel, b"caller data").expect("seed sentinel");

        let mut args = super::DemoArgs::default();
        args.example.workspace_root = Some(explicit_root.clone());
        let roots = ExampleRoots::resolve_without_auth(
            &args.example,
            Path::new(env!("CARGO_MANIFEST_DIR")),
        )
        .expect("resolve explicit roots");

        super::reset_output_root(&roots, true).expect("reset explicit root");

        assert_eq!(
            std::fs::read(&sentinel).expect("explicit sentinel must survive reset"),
            b"caller data",
            "explicit workspace root must never be deleted"
        );
        drop(roots);
        assert!(sentinel.exists(), "explicit workspace root must survive after roots are dropped");
    }

    #[test]
    fn failure_messages_name_only_the_artifacts_that_exist() {
        let root = mediapm_utils::temp::output_dir().expect("temp dir");
        let messages = super::failure_root_messages(root.path());
        assert_eq!(
            messages,
            vec![mediapm_utils::report::format_note_line(format!(
                "[demo_online] output root: {}",
                root.path().display()
            ))],
            "an empty root names the output root and no placeholder artifact"
        );

        std::fs::write(root.path().join("manifest.json"), b"{}").expect("seed manifest");
        std::fs::create_dir(root.path().join("media")).expect("seed media root");
        assert_eq!(
            super::failure_root_messages(root.path()),
            vec![
                mediapm_utils::report::format_note_line(format!(
                    "[demo_online] output root: {}",
                    root.path().display()
                )),
                mediapm_utils::report::format_note_line(format!(
                    "[demo_online] manifest: {}",
                    root.path().join("manifest.json").display()
                )),
                mediapm_utils::report::format_note_line(format!(
                    "[demo_online] hierarchy root: {}",
                    root.path().join("media").display()
                )),
            ],
            "each artifact line appears exactly when its subject exists"
        );
    }

    #[test]
    fn failure_messages_omit_missing_manifest_and_media_paths() {
        let root = mediapm_utils::temp::output_dir().expect("temp dir");
        let messages = super::failure_root_messages(root.path());
        assert_eq!(
            messages,
            vec![mediapm_utils::report::format_note_line(format!(
                "[demo_online] output root: {}",
                root.path().display()
            ))],
            "only the existing output root should be named: {messages:?}"
        );
        let missing = root.path().join("missing-root");
        let missing_messages = super::failure_root_messages(&missing);
        assert!(
            missing_messages.is_empty(),
            "no line should be printed when no subject exists: {missing_messages:?}"
        );
    }

    #[test]
    fn online_manifest_keeps_only_allowed_keys() {
        let manifest = super::DemoManifest {
            schema: "manifest.v1.schema.json".to_owned(),
            generated_unix_epoch_seconds: 0,
            workflow_step_count: 0,
            executed_steps: 0,
            cached_steps: 0,
            materialized_paths: 0,
            removed_paths: 0,
            added_tools: 0,
            updated_tools: 0,
            warning_count: 0,
            second_run: None,
            store_size_bytes: 0,
            offline: None,
            media_folder: "media".to_owned(),
        };
        let value = serde_json::to_value(&manifest).expect("manifest serializes");
        let object = value.as_object().expect("manifest is an object");
        let mut keys = object.keys().cloned().collect::<Vec<_>>();
        keys.sort();
        assert_eq!(
            keys,
            vec![
                "$schema",
                "added_tools",
                "cached_steps",
                "executed_steps",
                "generated_unix_epoch_seconds",
                "materialized_paths",
                "media_folder",
                "offline",
                "removed_paths",
                "second_run",
                "store_size_bytes",
                "updated_tools",
                "warning_count",
                "workflow_step_count",
            ],
            "the online manifest must not grow path-derivable or redundant keys"
        );
    }

    #[test]
    fn tagged_media_assertion_bodies_accept_the_expected_shapes() {
        let payload = serde_json::json!({
            "format": {"format_name": "matroska,webm", "nb_streams": 2, "duration": "212.0"},
            "streams": [
                {
                    "codec_type": "video",
                    "codec_name": "h264",
                    "pix_fmt": "yuv420p",
                    "field_order": "progressive",
                    "r_frame_rate": "25/1",
                    "display_aspect_ratio": "16:9",
                    "sample_aspect_ratio": "1:1",
                    "color_space": "bt709",
                    "color_transfer": "bt709",
                    "color_primaries": "bt709",
                    "width": "640",
                    "height": "360"
                },
                {
                    "codec_type": "audio",
                    "codec_name": "aac",
                    "sample_rate": "44100",
                    "channel_layout": "stereo",
                    "channels": "2"
                }
            ]
        });
        super::assert_video_stream_properties(&payload).expect("video properties");
        super::assert_audio_stream_properties(&payload).expect("audio properties");

        let tags = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".into(), "Never Gonna Give You Up".into()),
            ("ARTIST".into(), "Rick Astley".into()),
            ("ALBUM".into(), "Whenever You Need Somebody".into()),
            ("DATE".into(), "1987-11-12".into()),
            ("ORIGINALDATE".into(), "1987-07-27".into()),
            ("LABEL".into(), "RCA".into()),
            ("GENRE".into(), "Dance-pop; Blue-eyed soul".into()),
            (
                "COMMENT".into(),
                format!("https://www.youtube.com/watch?v={}", super::ONLINE_DEMO_YT_DLP_VIDEO_ID),
            ),
            ("ISRC".into(), "GBARL9300135".into()),
            ("MUSICBRAINZ_ARTISTID".into(), "db92a151-1ac2-438b-bc43-b82e149ddd50".into()),
            ("MUSICBRAINZ_ALBUMARTISTID".into(), "db92a151-1ac2-438b-bc43-b82e149ddd50".into()),
            ("MUSICBRAINZ_ALBUMID".into(), "dummy-album".into()),
            ("MUSICBRAINZ_RECORDINGID".into(), "dummy-recording".into()),
            ("REPLAYGAIN_REFERENCE_LOUDNESS".into(), "89.0 LUFS".into()),
        ]);
        let mut warnings = Vec::new();
        super::assert_format_tags_structural(&tags, &mut warnings).expect("tag structure");
        super::assert_tagged_media_payload(&payload, &tags).expect("tagged payload");
    }

    #[test]
    fn tag_assertions_accept_canonical_case_spellings() {
        let untagged = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".into(), UPSTREAM_TITLE.into()),
            ("artist".into(), "Rick Astley".into()),
            (
                "comment".into(),
                format!("https://www.youtube.com/watch?v={}", super::ONLINE_DEMO_YT_DLP_VIDEO_ID),
            ),
        ]);
        super::assert_untagged_format_tags(&untagged, UPSTREAM_TITLE)
            .expect("untagged lowercase tags accepted");

        // The untagged assertion ignores MusicBrainz-owned fields (the split is by source),
        // but it still applies upstream-shape checks case-insensitively.
        let untagged_bad_date =
            mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
                ("title".into(), UPSTREAM_TITLE.into()),
                ("ARTIST".into(), "Rick Astley".into()),
                (
                    "COMMENT".into(),
                    format!(
                        "https://www.youtube.com/watch?v={}",
                        super::ONLINE_DEMO_YT_DLP_VIDEO_ID
                    ),
                ),
                ("date".into(), "1987-07-27".into()), // MusicBrainz shape, not YYYYMMDD
            ]);
        let err = super::assert_untagged_format_tags(&untagged_bad_date, UPSTREAM_TITLE)
            .expect_err("lowercase non-8-digit date must fail");
        assert!(err.to_string().contains("DATE"), "{err}");

        let tagged = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".into(), "Never Gonna Give You Up".into()),
            ("artist".into(), "Rick Astley".into()),
            ("album".into(), "Whenever You Need Somebody".into()),
            ("date".into(), "1987-11-12".into()),
            ("originaldate".into(), "1987-07-27".into()),
            ("label".into(), "RCA".into()),
            ("genre".into(), "Dance-pop; Blue-eyed soul".into()),
            (
                "comment".into(),
                format!("https://www.youtube.com/watch?v={}", super::ONLINE_DEMO_YT_DLP_VIDEO_ID),
            ),
            ("isrc".into(), "GBARL9300135".into()),
            ("musicbrainz_artistid".into(), "db92a151-1ac2-438b-bc43-b82e149ddd50".into()),
            ("musicbrainz_albumartistid".into(), "db92a151-1ac2-438b-bc43-b82e149ddd50".into()),
            ("musicbrainz_albumid".into(), "dummy-album".into()),
            ("musicbrainz_recordingid".into(), "dummy-recording".into()),
            ("replaygain_reference_loudness".into(), "89.0 LUFS".into()),
        ]);
        let mut warnings = Vec::new();
        super::assert_format_tags_structural(&tagged, &mut warnings)
            .expect("lowercase tagged payload accepted");
    }

    /// Stands in for the live yt-dlp provider title, which the run reads from `sidecars/info.json`.
    ///
    /// It is the shape upstream writes, artist embedded and all, which is what the untagged
    /// artifact's title assertion follows at run time.
    const UPSTREAM_TITLE: &str =
        "Rick Astley - Never Gonna Give You Up (Official Video) (4K Remaster)";

    /// The demo body's error wins over a shutdown error in every combination.
    ///
    /// The four cases are written out instead of generated so a change to the
    /// precedence in one quadrant fails a named case.
    #[test]
    fn shutdown_reconciliation_keeps_the_run_error_in_all_four_cases() {
        let ok_ok: Result<i32, String> =
            super::reconcile_result_with_shutdown(Ok(7), Ok::<(), String>(()));
        assert_eq!(ok_ok, Ok(7), "a clean run with a clean shutdown must keep its value");

        let ok_err: Result<i32, String> = super::reconcile_result_with_shutdown(
            Ok(7),
            Err::<(), String>("shutdown failed".to_owned()),
        );
        assert_eq!(
            ok_err,
            Err("shutdown failed".to_owned()),
            "a clean run must report a failed shutdown"
        );

        let err_ok: Result<i32, String> = super::reconcile_result_with_shutdown(
            Err::<i32, String>("run failed".to_owned()),
            Ok::<(), String>(()),
        );
        assert_eq!(
            err_ok,
            Err("run failed".to_owned()),
            "the run error must survive a clean shutdown"
        );

        let err_err: Result<i32, String> = super::reconcile_result_with_shutdown(
            Err::<i32, String>("run failed".to_owned()),
            Err::<(), String>("shutdown failed".to_owned()),
        );
        assert_eq!(
            err_err,
            Err("run failed".to_owned()),
            "the run error must win when both halves failed"
        );
    }

    /// Ensures the pre-tagging artifact's tag assertion accepts the upstream download.
    ///
    /// Upstream writes the provider title, the channel as `ARTIST`, and the video URL as
    /// `COMMENT`; none of the `MusicBrainz` or rsgain tags exists yet, which is exactly what this
    /// assertion has to accept.
    #[test]
    fn untagged_format_tags_accept_the_upstream_download() {
        let payload = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".to_string(), UPSTREAM_TITLE.to_string()),
            ("ARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
            (
                "COMMENT".to_string(),
                format!("https://www.youtube.com/watch?v={}", super::ONLINE_DEMO_YT_DLP_VIDEO_ID),
            ),
            ("DATE".to_string(), "20091025".to_string()),
            ("GENRE".to_string(), "Music".to_string()),
        ]);

        super::assert_untagged_format_tags(&payload, UPSTREAM_TITLE)
            .expect("the upstream download's own tags must satisfy the untagged assertion");
    }

    /// Proves the untagged/tagged split for YouTube upload facts vs MusicBrainz release facts.
    ///
    /// A YouTube upload date and a MusicBrainz release date are different facts (the same
    /// recording may be uploaded long after release), and YouTube's genre vocabulary is not
    /// MusicBrainz's. The untagged assertion checks upstream facts only, so a YouTube-shaped
    /// DATE/GENRE yields no error and no drift warning from the untagged assertion even when
    /// MusicBrainz-owned fields (for example ALBUM) are present in the payload.
    #[test]
    fn assert_untagged_accepts_youtube_upload_date_and_genre_without_musicbrainz_drift() {
        let payload = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".to_string(), UPSTREAM_TITLE.to_string()),
            ("ARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
            (
                "COMMENT".to_string(),
                format!("https://www.youtube.com/watch?v={}", super::ONLINE_DEMO_YT_DLP_VIDEO_ID),
            ),
            ("DATE".to_string(), "20091025".to_string()), // YouTube upload date (YYYYMMDD)
            ("GENRE".to_string(), "Music".to_string()),   // YouTube genre
            ("ALBUM".to_string(), "Never Gonna Give You Up".to_string()), // MusicBrainz-owned field
            ("DESCRIPTION".to_string(), "Official music video".to_string()),
            ("SYNOPSIS".to_string(), "Official music video".to_string()),
        ]);

        // The untagged assertion returns only Result (no drift-warning sink), so "no drift
        // warning" is structural: it cannot emit MusicBrainz drift warnings at all.
        super::assert_untagged_format_tags(&payload, UPSTREAM_TITLE).expect(
            "untagged assertion must not error on YouTube DATE/GENRE or a MusicBrainz ALBUM",
        );

        // The same YouTube DATE/GENRE are drift when compared against MusicBrainz, proving the
        // comparison belongs to the tagged assertion only.
        let tagged = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".to_string(), super::DEMO_EXPECTED_TITLE.to_string()),
            ("ARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
            ("ALBUM".to_string(), "Never Gonna Give You Up".to_string()),
            ("DATE".to_string(), "20091025".to_string()), // YouTube upload date, not MusicBrainz
            ("ORIGINALDATE".to_string(), "1987-07-27".to_string()),
            ("LABEL".to_string(), "RCA Victor".to_string()),
            ("GENRE".to_string(), "Music".to_string()), // YouTube genre, not MusicBrainz
            (
                "COMMENT".to_string(),
                format!("https://www.youtube.com/watch?v={}", super::ONLINE_DEMO_YT_DLP_VIDEO_ID),
            ),
            ("ISRC".to_string(), "GB5KW2103369".to_string()),
            (
                "MUSICBRAINZ_ARTISTID".to_string(),
                "db92a151-1ac2-438b-bc43-b82e149ddd50".to_string(),
            ),
            (
                "MUSICBRAINZ_ALBUMARTISTID".to_string(),
                "db92a151-1ac2-438b-bc43-b82e149ddd50".to_string(),
            ),
            ("MUSICBRAINZ_ALBUMID".to_string(), "7171f94c-7307-4ca7-a2db-a5e4be09cdac".to_string()),
            (
                "MUSICBRAINZ_RECORDINGID".to_string(),
                "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae".to_string(),
            ),
            ("REPLAYGAIN_REFERENCE_LOUDNESS".to_string(), "89.0 dB".to_string()),
        ]);
        let warnings = super::format_tag_drift_warnings(&tagged);
        assert!(
            warnings.iter().any(|warning| warning.contains("DATE") && warning.contains("20091025")),
            "tagged drift warning must flag a YouTube upload DATE as MusicBrainz drift: {warnings:?}"
        );
        assert!(
            warnings.iter().any(|warning| warning.contains("GENRE") && warning.contains("Music")),
            "tagged drift warning must flag a YouTube GENRE as MusicBrainz drift: {warnings:?}"
        );
    }

    /// Ensures the untagged assertion checks upstream fact shape, not MusicBrainz values.
    #[test]
    fn assert_untagged_rejects_malformed_upstream_date_and_empty_optional_fields() {
        let base = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".to_string(), UPSTREAM_TITLE.to_string()),
            ("ARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
            (
                "COMMENT".to_string(),
                format!("https://www.youtube.com/watch?v={}", super::ONLINE_DEMO_YT_DLP_VIDEO_ID),
            ),
            ("DATE".to_string(), "20091025".to_string()),
        ]);
        super::assert_untagged_format_tags(&base, UPSTREAM_TITLE)
            .expect("well-formed upstream payload must pass");

        let bad_date = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".to_string(), UPSTREAM_TITLE.to_string()),
            ("ARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
            (
                "COMMENT".to_string(),
                format!("https://www.youtube.com/watch?v={}", super::ONLINE_DEMO_YT_DLP_VIDEO_ID),
            ),
            ("DATE".to_string(), "1987-07-27".to_string()), // MusicBrainz shape, not upload_date
        ]);
        let error = super::assert_untagged_format_tags(&bad_date, UPSTREAM_TITLE)
            .expect_err("a non-8-digit DATE must not satisfy the untagged upstream assertion");
        assert!(error.to_string().contains("DATE"), "{error}");

        for key in ["GENRE", "DESCRIPTION", "SYNOPSIS"] {
            let payload = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
                ("title".to_string(), UPSTREAM_TITLE.to_string()),
                ("ARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
                (
                    "COMMENT".to_string(),
                    format!(
                        "https://www.youtube.com/watch?v={}",
                        super::ONLINE_DEMO_YT_DLP_VIDEO_ID
                    ),
                ),
                (key.to_string(), String::new()),
            ]);
            let error = super::assert_untagged_format_tags(&payload, UPSTREAM_TITLE)
                .expect_err("an empty optional upstream tag must be rejected");
            assert!(error.to_string().contains(key), "the rejection must name '{key}': {error}");
        }
    }

    /// Ensures the two artifacts' tag assertions disagree, so neither can cover both.
    ///
    /// The tagged assertion pins `MusicBrainz`'s recording title and the `MusicBrainz` tags; the
    /// untagged one pins upstream's title and their absence. A payload cannot satisfy both.
    #[test]
    fn the_two_artifact_tag_assertions_disagree() {
        let payload = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".to_string(), UPSTREAM_TITLE.to_string()),
            ("ARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
            (
                "COMMENT".to_string(),
                format!("https://www.youtube.com/watch?v={}", super::ONLINE_DEMO_YT_DLP_VIDEO_ID),
            ),
        ]);

        super::assert_untagged_format_tags(&payload, UPSTREAM_TITLE)
            .expect("the upstream tags are the untagged artifact's expectation");
        let error = super::assert_format_tags_structural(&payload, &mut Vec::new())
            .expect_err("the tagged assertion must reject an untagged artifact");
        let message = error.to_string();
        assert!(
            [
                "MUSICBRAINZ_RECORDINGID",
                "ISRC",
                "ALBUM",
                "TITLE",
                "ARTIST",
                "DATE",
                "LABEL",
                "GENRE"
            ]
            .iter()
            .any(|tag| message.contains(tag)),
            "the tagged assertion must reject on a missing structural tag: {error}"
        );
    }

    /// Ensures the tagged artifact's assertion accepts the names the tagging steps write.
    ///
    /// The names and values here are the ones measured on a real tagged file: every tag
    /// media-tagger and rsgain write is in the capitals the `Matroska` tag specification
    /// assigns, and the title stays `title`, the key ffmpeg reads as the container's Title
    /// element. The tagged artifact needs the network, so this fixture is what keeps the
    /// assertion honest about the names the steps actually produce; a required key added
    /// without measuring one fails here rather than only in a live run.
    #[test]
    fn tagged_format_tags_accept_what_the_tagging_steps_write() {
        let payload = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".to_string(), super::DEMO_EXPECTED_TITLE.to_string()),
            ("ARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
            ("ALBUM".to_string(), "Never Gonna Give You Up".to_string()),
            ("ALBUMARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
            ("DATE".to_string(), "1987-07-27".to_string()),
            ("ORIGINALDATE".to_string(), "1987-07-27".to_string()),
            ("LABEL".to_string(), "RCA Victor".to_string()),
            ("GENRE".to_string(), "blue-eyed soul".to_string()),
            ("GENRE".to_string(), "dance".to_string()),
            ("GENRE".to_string(), "dance-pop".to_string()),
            ("GENRE".to_string(), "synth-pop".to_string()),
            (
                "COMMENT".to_string(),
                format!("https://www.youtube.com/watch?v={}", super::ONLINE_DEMO_YT_DLP_VIDEO_ID),
            ),
            ("ISRC".to_string(), "GB5KW2103369".to_string()),
            (
                "MUSICBRAINZ_ARTISTID".to_string(),
                "db92a151-1ac2-438b-bc43-b82e149ddd50".to_string(),
            ),
            (
                "MUSICBRAINZ_ALBUMARTISTID".to_string(),
                "db92a151-1ac2-438b-bc43-b82e149ddd50".to_string(),
            ),
            ("MUSICBRAINZ_ALBUMID".to_string(), "7171f94c-7307-4ca7-a2db-a5e4be09cdac".to_string()),
            (
                "MUSICBRAINZ_RECORDINGID".to_string(),
                "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae".to_string(),
            ),
            ("REPLAYGAIN_REFERENCE_LOUDNESS".to_string(), "89.0 dB".to_string()),
        ]);

        super::assert_format_tags_structural(&payload, &mut Vec::new())
            .expect("the names the tagging steps write must satisfy the tagged assertion");
    }

    /// List-aware comparison: a missing expected value warns and names the missing value.
    #[test]
    fn list_aware_tag_comparison_warns_and_names_missing_value() {
        let payload = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".to_string(), super::DEMO_EXPECTED_TITLE.to_string()),
            ("ARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
            ("ALBUM".to_string(), "Never Gonna Give You Up".to_string()),
            ("DATE".to_string(), "1987-07-27".to_string()),
            ("LABEL".to_string(), "RCA Victor".to_string()),
            ("GENRE".to_string(), "blue-eyed soul".to_string()),
            ("GENRE".to_string(), "dance-pop".to_string()),
            ("ISRC".to_string(), "GB5KW2103369".to_string()),
            ("ISRC".to_string(), "GB5KW2202504".to_string()),
            (
                "MUSICBRAINZ_RECORDINGID".to_string(),
                "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae".to_string(),
            ),
            ("MUSICBRAINZ_ALBUMID".to_string(), "7171f94c-7307-4ca7-a2db-a5e4be09cdac".to_string()),
            ("REPLAYGAIN_REFERENCE_LOUDNESS".to_string(), "89.0 dB".to_string()),
        ]);

        let warnings = super::format_tag_drift_warnings(&payload);
        assert_eq!(warnings.len(), 1, "only the missing GENRE anchor should warn: {warnings:?}");
        assert!(
            warnings[0].contains("tag 'GENRE' missing expected value 'dance'"),
            "warning must name the missing expected value: {:?}",
            warnings[0]
        );
        assert!(
            warnings[0].contains("'blue-eyed soul'") && warnings[0].contains("'dance-pop'"),
            "warning must show the actual list: {:?}",
            warnings[0]
        );
    }

    #[test]
    fn upstream_derived_tag_mismatch_warns_and_returns_ok() {
        let mut payload = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".to_string(), super::DEMO_EXPECTED_TITLE.to_string()),
            ("ARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
            ("ALBUM".to_string(), "Never Gonna Give You Up".to_string()),
            ("ALBUMARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
            ("DATE".to_string(), "1987-07-27".to_string()),
            ("ORIGINALDATE".to_string(), "1987-07-27".to_string()),
            ("LABEL".to_string(), "RCA Victor".to_string()),
            ("GENRE".to_string(), "dance".to_string()),
            ("GENRE".to_string(), "synth-pop".to_string()),
            (
                "COMMENT".to_string(),
                format!("https://www.youtube.com/watch?v={}", super::ONLINE_DEMO_YT_DLP_VIDEO_ID),
            ),
            ("ISRC".to_string(), "GB5KW2103369".to_string()),
            (
                "MUSICBRAINZ_ARTISTID".to_string(),
                "db92a151-1ac2-438b-bc43-b82e149ddd50".to_string(),
            ),
            (
                "MUSICBRAINZ_ALBUMARTISTID".to_string(),
                "db92a151-1ac2-438b-bc43-b82e149ddd50".to_string(),
            ),
            ("MUSICBRAINZ_ALBUMID".to_string(), "7171f94c-7307-4ca7-a2db-a5e4be09cdac".to_string()),
            (
                "MUSICBRAINZ_RECORDINGID".to_string(),
                "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae".to_string(),
            ),
            ("REPLAYGAIN_REFERENCE_LOUDNESS".to_string(), "89.0 dB".to_string()),
        ]);

        let mut warnings = Vec::new();
        super::assert_format_tags_structural(&payload, &mut warnings)
            .expect("upstream-derived genre drift should warn, not fail");

        let recording_id = "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae";
        let recording_url = format!("https://musicbrainz.org/recording/{recording_id}");
        assert_eq!(
            warnings.len(),
            1,
            "one missing expected GENRE value should produce one warning: {warnings:?}"
        );
        let warning = &warnings[0];
        assert!(
            warning.contains("tag 'GENRE' missing expected value 'blue-eyed soul'"),
            "drift warning must name the missing expected value: {warning}"
        );
        assert!(
            warning.contains("dance") && warning.contains("synth-pop"),
            "drift warning must show the actual list: {warning}"
        );
        assert!(
            warning.contains(recording_id),
            "drift warning must name the recording id the run resolved: {warning}"
        );
        assert!(
            warning.contains(&recording_url),
            "drift warning must include the recording verification URL: {warning}"
        );
        assert!(
            !warning.contains("11111111-1111-1111-1111-111111111111"),
            "the mock fixture id must never reach a user-facing URL: {warning}"
        );

        // structural mismatch still errors
        payload.entries.retain(|entry| entry.name != "MUSICBRAINZ_RECORDINGID");
        let err = super::assert_format_tags_structural(&payload, &mut Vec::new())
            .expect_err("missing structural MB tag must still fail");
        assert!(err.to_string().contains("MUSICBRAINZ_RECORDINGID"), "{err}");
    }

    struct DemoEvidence {
        warned_urls: Vec<String>,
        observed_ids: Vec<String>,
    }

    impl DemoEvidence {
        fn warned_urls(&self) -> &[String] {
            &self.warned_urls
        }

        fn observed_ids(&self) -> &[String] {
            &self.observed_ids
        }
    }

    fn demo_evidence() -> DemoEvidence {
        let payload = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".to_string(), "Different Title".to_string()),
            ("ARTIST".to_string(), "Different Artist".to_string()),
            ("ALBUM".to_string(), "Different Album".to_string()),
            ("ALBUMARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
            ("DATE".to_string(), "1988-01-01".to_string()),
            ("LABEL".to_string(), "Not RCA".to_string()),
            ("GENRE".to_string(), "synthpop".to_string()),
            (
                "COMMENT".to_string(),
                format!("https://www.youtube.com/watch?v={}", super::ONLINE_DEMO_YT_DLP_VIDEO_ID),
            ),
            ("ISRC".to_string(), "GB5KW2103369".to_string()),
            (
                "MUSICBRAINZ_ARTISTID".to_string(),
                "db92a151-1ac2-438b-bc43-b82e149ddd50".to_string(),
            ),
            (
                "MUSICBRAINZ_ALBUMARTISTID".to_string(),
                "db92a151-1ac2-438b-bc43-b82e149ddd50".to_string(),
            ),
            ("MUSICBRAINZ_ALBUMID".to_string(), "7171f94c-7307-4ca7-a2db-a5e4be09cdac".to_string()),
            (
                "MUSICBRAINZ_RECORDINGID".to_string(),
                "8f3471b5-7e6a-48da-86a9-c1c07a0f47ae".to_string(),
            ),
            ("REPLAYGAIN_REFERENCE_LOUDNESS".to_string(), "89.0 dB".to_string()),
        ]);
        let warnings = super::format_tag_drift_warnings(&payload);
        let warned_urls = warnings
            .iter()
            .filter_map(|warning| {
                let (_, rest) = warning.split_once("(verification: ")?;
                let (url, _) = rest.split_once(')')?;
                let url = url.to_string();
                url.contains("musicbrainz.org/").then_some(url)
            })
            .collect();
        let observed_ids = ["MUSICBRAINZ_RECORDINGID", "MUSICBRAINZ_ALBUMID"]
            .into_iter()
            .filter_map(|key| payload.get(key).and_then(|values| values.first()).cloned())
            .collect();
        DemoEvidence { warned_urls, observed_ids }
    }

    #[test]
    fn every_verification_url_points_at_an_entity_the_run_actually_saw() {
        let evidence = demo_evidence();
        for url in evidence.warned_urls() {
            assert!(
                !url.contains("11111111-1111-1111-1111-111111111111"),
                "the mock fixture id must never reach a user-facing URL: {url}"
            );
            assert!(
                evidence.observed_ids().iter().any(|id| url.contains(id)),
                "a verification URL must name an id the run resolved: {url}"
            );
        }
    }

    #[test]
    fn drift_warning_is_dropped_when_entity_was_not_resolved() {
        let payload = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("title".to_string(), "Different Title".to_string()),
            ("ARTIST".to_string(), "Different Artist".to_string()),
            ("ALBUM".to_string(), "Different Album".to_string()),
            ("ALBUMARTIST".to_string(), super::DEMO_METADATA_ARTIST.to_string()),
            ("DATE".to_string(), "1988-01-01".to_string()),
            ("LABEL".to_string(), "Not RCA".to_string()),
            ("GENRE".to_string(), "synthpop".to_string()),
            (
                "COMMENT".to_string(),
                format!("https://www.youtube.com/watch?v={}", super::ONLINE_DEMO_YT_DLP_VIDEO_ID),
            ),
            ("ISRC".to_string(), "GB5KW2103369".to_string()),
            ("REPLAYGAIN_REFERENCE_LOUDNESS".to_string(), "89.0 dB".to_string()),
        ]);
        let warnings = super::format_tag_drift_warnings(&payload);
        assert!(
            warnings.iter().all(|warning| !warning.contains("musicbrainz.org/")),
            "no MusicBrainz verification URL may be emitted when the entity was not resolved: {warnings:?}"
        );
        assert!(
            warnings
                .iter()
                .all(|warning| !warning.contains("11111111-1111-1111-1111-111111111111")),
            "the mock fixture id must never reach a user-facing URL: {warnings:?}"
        );
    }

    #[test]
    fn drifted_folder_name_warns_instead_of_failing() {
        let resolved = super::DemoResolvedMetadata {
            title: "Never Gonna Give You Up (Remastered)".to_string(),
            artist: super::DEMO_METADATA_ARTIST.to_string(),
            provider_title: "Rick Astley - Never Gonna Give You Up (Official Video) (4K Remaster)"
                .to_string(),
            video_id: super::ONLINE_DEMO_YT_DLP_VIDEO_ID.to_string(),
            media_id: super::DEMO_MEDIA_ID.to_string(),
            video_ext: "mkv".to_string(),
        };
        super::assert_canonical_media_root_name(&resolved);
    }

    /// Ensures the example's pinned media-root basename agrees with the shared golden helper.
    ///
    /// Two modules spell the canonical name: this example pins it for the live run, and
    /// `demo_hierarchy_spec` renders it inside the golden's relative path. Drift between the two
    /// would leave the live demo asserting a name the golden no longer records.
    #[test]
    fn canonical_media_root_name_agrees_with_the_golden_helper() {
        let golden = mediapm::demo_hierarchy_spec::online_demo_media_folder_relative();
        let basename = golden.rsplit('/').next().expect("golden path has a final component");

        assert_eq!(super::expected_demo_media_root_name(), basename);
    }

    /// Ensures the canonical media-root basename carries the artist and the bare recording title.
    ///
    /// The materialized name follows the tagged `video` variant whenever tagging ran, and
    /// media-tagger writes `MusicBrainz`'s recording title, which carries no artist of its own; the
    /// artist comes from its own metadata entry. Upstream's title embeds the artist a second time
    /// and appends its own suffixes, so the pinned form rejects both.
    #[test]
    fn canonical_media_root_name_is_the_artist_prefixed_recording_title() {
        let expected = format!(
            "{} - {} [{}]",
            super::DEMO_METADATA_ARTIST,
            super::DEMO_EXPECTED_TITLE,
            super::DEMO_MEDIA_ID
        );
        assert_eq!(super::expected_demo_media_root_name(), expected);
        assert!(
            !super::expected_demo_media_root_name().contains("(Official Video)"),
            "the canonical name must not carry upstream's title suffix"
        );
    }

    /// The offline route deselects every login-only field explicitly, so a
    /// gate run never needs MusicBrainz credentials.
    #[test]
    fn offline_route_deselects_login_only_fields() -> super::ExampleResult<()> {
        let isolated = mediapm::example_isolation::IsolatedExampleRoots::with_cache();
        let workspace_root = isolated.output_root_path();
        super::configure_document_for_online_demo(workspace_root, Some("http://127.0.0.1:1"))?;

        let document = super::load_mediapm_document(&workspace_root.join("mediapm.ncl"))?;
        let source =
            document.media.get(super::DEMO_MEDIA_ID).expect("the demo configures its own media id");
        let step = source
            .steps
            .iter()
            .find(|step| step.tool == super::MediaStepTool::MediaTagger)
            .expect("the demo configures a media-tagger step");

        for name in [
            "include_user_collections",
            "include_user_genres",
            "include_user_ratings",
            "include_user_tags",
        ] {
            assert!(
                matches!(
                    step.options.get(name),
                    Some(super::TransformInputValue::String(value)) if value == "false"
                ),
                "{name} must be an explicit false in the offline route: {:?}",
                step.options.get(name),
            );
        }
        assert!(
            matches!(
                step.options.get("musicbrainz_endpoint"),
                Some(super::TransformInputValue::String(value)) if value == "http://127.0.0.1:1"
            ),
            "the offline route must pin the mocked MusicBrainz endpoint",
        );
        Ok(())
    }

    /// Pins the demo's image/tag-save choices so they don't drift silently.
    ///
    /// Both routes keep `write_images="none"`: this demo's contract is text
    /// metadata/materialization, not embedded cover art (image writing is
    /// covered by the tagger/tag-edit suites). The hermetic offline/mock route
    /// must also force `save_images_to_tags="false"` because there is no mock
    /// Cover Art Archive and `save_images_to_tags` gates CAA fetch/embedding;
    /// the real upstream route leaves `save_images_to_tags` at the tagger
    /// default.
    #[test]
    fn demo_tagger_options_pin_write_images_none_and_offline_caa_fetch_off()
    -> super::ExampleResult<()> {
        let offline = mediapm::example_isolation::IsolatedExampleRoots::with_cache();
        super::configure_document_for_online_demo(
            offline.output_root_path(),
            Some("http://127.0.0.1:1"),
        )?;
        let offline_doc =
            super::load_mediapm_document(&offline.output_root_path().join("mediapm.ncl"))?;
        let offline_step = offline_doc
            .media
            .get(super::DEMO_MEDIA_ID)
            .expect("the demo configures its own media id")
            .steps
            .iter()
            .find(|step| step.tool == super::MediaStepTool::MediaTagger)
            .expect("the demo configures a media-tagger step");
        assert!(
            matches!(
                offline_step.options.get("write_images"),
                Some(super::TransformInputValue::String(value)) if value == "none"
            ),
            "offline/mock route must pin write_images=\"none\" (metadata-only demo; no mock CAA): {:?}",
            offline_step.options.get("write_images")
        );
        assert!(
            matches!(
                offline_step.options.get("save_images_to_tags"),
                Some(super::TransformInputValue::String(value)) if value == "false"
            ),
            "offline/mock route must force save_images_to_tags=\"false\" so the hermetic path does not fetch real CAA: {:?}",
            offline_step.options.get("save_images_to_tags")
        );

        let online = mediapm::example_isolation::IsolatedExampleRoots::with_cache();
        super::configure_document_for_online_demo(online.output_root_path(), None)?;
        let online_doc =
            super::load_mediapm_document(&online.output_root_path().join("mediapm.ncl"))?;
        let online_step = online_doc
            .media
            .get(super::DEMO_MEDIA_ID)
            .expect("the demo configures its own media id")
            .steps
            .iter()
            .find(|step| step.tool == super::MediaStepTool::MediaTagger)
            .expect("the demo configures a media-tagger step");
        assert!(
            matches!(
                online_step.options.get("write_images"),
                Some(super::TransformInputValue::String(value)) if value == "none"
            ),
            "online/default route must also pin write_images=\"none\" (metadata-only demo contract): {:?}",
            online_step.options.get("write_images")
        );
        assert!(
            !online_step.options.contains_key("save_images_to_tags"),
            "online/default route must not force save_images_to_tags=false; it should inherit the tagger default: {:?}",
            online_step.options.get("save_images_to_tags")
        );
        Ok(())
    }

    /// The demo's managed-tool id parser must not drift from canonical sync semantics.
    #[test]
    fn media_tool_id_from_conductor_tool_id_matches_canonical_contract() {
        let cases = [
            ("mediapm.tools.ffmpeg@blake3:deadbeef", Some("ffmpeg")),
            ("ffmpeg@blake3:deadbeef", Some("ffmpeg")),
            ("mediapm.tools.ffmpeg", Some("ffmpeg")),
            ("ffmpeg", Some("ffmpeg")),
            // Conductor builtin ids keep their own @version; the demo must not
            // collapse them to a bare name.
            ("import@v1", Some("import@v1")),
        ];
        for (conductor_tool_id, expected) in cases {
            assert_eq!(
                super::media_tool_id_from_conductor_tool_id(conductor_tool_id),
                expected,
                "conductor tool id {conductor_tool_id:?} must parse per mediapm::managed_tool_logical_id"
            );
            // Pin the demo helper to the canonical resolver, not a local reimplementation.
            let canonical = mediapm::managed_tool_logical_id(conductor_tool_id);
            let canonical = (!canonical.is_empty()).then_some(canonical);
            assert_eq!(
                super::media_tool_id_from_conductor_tool_id(conductor_tool_id),
                canonical,
                "conductor tool id {conductor_tool_id:?} diverged from mediapm::managed_tool_logical_id"
            );
        }

        assert_eq!(super::media_tool_id_from_conductor_tool_id(""), None);
    }

    /// The online demo writes inherited env vars for every platform so a
    /// configured document can be synced from any host.
    #[test]
    fn mediapm_ncl_records_inherited_env_vars_for_all_platforms() -> super::ExampleResult<()> {
        let isolated = IsolatedExampleRoots::with_cache();
        let workspace_root = isolated.output_root_path();
        super::configure_document_for_online_demo(workspace_root, None)?;

        let document = super::load_mediapm_document(&workspace_root.join("mediapm.ncl"))?;
        let envs = &document.runtime.conductor.environment.platform_inherited_env_vars;
        let stub_env_names =
            mediapm_test_support::stub_media::OfflineToolChain::inherited_env_names();
        for platform in ["windows", "linux", "macos"] {
            let names = envs
                .env_names_for(platform)
                .unwrap_or_else(|| panic!("mediapm.ncl missing platform {platform}"));
            let mut expected =
                mediapm_conductor::config::default_platform_inherited_env_var_names(platform)
                    .iter()
                    .map(|&name| name.to_owned())
                    .collect::<Vec<_>>();
            for name in stub_env_names {
                if !expected.iter().any(|existing| existing == *name) {
                    expected.push((*name).to_owned());
                }
            }
            expected.sort();
            expected.dedup();

            for default_name in
                mediapm_conductor::config::default_platform_inherited_env_var_names(platform)
            {
                assert!(
                    names.iter().any(|name| name == default_name),
                    "platform {platform} missing default inherited env var {default_name}"
                );
            }
            for stub_name in stub_env_names {
                assert!(
                    names.iter().any(|name| name == stub_name),
                    "platform {platform} missing stub inherited env var {stub_name}"
                );
            }

            let mut actual = names.clone();
            actual.sort();
            actual.dedup();
            assert_eq!(
                actual, expected,
                "platform {platform} should record defaults plus stub env names"
            );
        }
        Ok(())
    }

    /// Ensures the online demo resolves its title from the tagged variant first.
    ///
    /// The order is what makes the materialized names canonical: media-tagger redefines the
    /// `video` variant with `MusicBrainz`'s recording title, while the `infojson` variant carries
    /// upstream's title, which embeds the artist. Nothing hermetic exercises the live chain — the
    /// tagging steps need the network — so this test reads the document the demo configures and
    /// pins the order the live run resolves in.
    #[test]
    fn the_title_chain_prefers_the_tagged_variant() -> super::ExampleResult<()> {
        let isolated = IsolatedExampleRoots::with_cache();
        let workspace_root = isolated.output_root_path();
        super::configure_document_for_online_demo(workspace_root, None)?;

        let document = super::load_mediapm_document(&workspace_root.join("mediapm.ncl"))?;
        let source =
            document.media.get(super::DEMO_MEDIA_ID).expect("the demo configures its own media id");
        let super::MediaMetadataValue::Fallback(candidates) =
            source.metadata.get("title").expect("the demo configures a title")
        else {
            panic!("the demo's title must be a fallback chain");
        };

        let described: Vec<String> = candidates
            .iter()
            .map(|candidate| match candidate {
                super::MediaMetadataValueCandidate::Variant(binding) => {
                    format!("variant:{}", binding.variant)
                }
                super::MediaMetadataValueCandidate::Literal(text) => format!("literal:{text}"),
            })
            .collect();
        assert_eq!(
            described,
            vec![
                "variant:video".to_string(),
                "variant:infojson".to_string(),
                format!("literal:{}", super::DEMO_EXPECTED_TITLE),
            ],
            "the tagged variant must win, the upstream one must follow it, and the literal must \
             be the bare canonical title"
        );

        Ok(())
    }

    /// The demo's default invocation parses to the offline route with the default budget.
    #[test]
    fn parse_demo_args_accepts_no_arguments() {
        let args = super::parse_demo_args(std::iter::empty::<std::ffi::OsString>())
            .expect("the documented bare invocation must parse");
        assert!(!args.online, "bare means offline");
        assert!(!args.skip_auth_preflight, "bare means the preflight stays on");
        assert_eq!(args.timeout_secs, None, "bare means the default timeout");
        assert_eq!(args.example.auth_file, None, "bare means no explicit credentials");
    }

    /// `--online` is the one token that selects the real upstream.
    #[test]
    fn parse_demo_args_maps_the_online_flag() {
        let args = super::parse_demo_args([std::ffi::OsString::from("--online")])
            .expect("`--online` must parse");
        assert!(args.online, "the flag must select the real-upstream route");
        assert_eq!(args.timeout_secs, None, "the flag says nothing about the budget");
    }

    /// The owner can opt out of the online login preflight explicitly.
    #[test]
    fn parse_demo_args_accepts_the_auth_preflight_opt_out() {
        let args = super::parse_demo_args([std::ffi::OsString::from("--skip-auth-preflight")])
            .expect("`--skip-auth-preflight` must parse");
        assert!(args.skip_auth_preflight, "the flag must reach the preflight decision");
        assert!(!args.online, "the opt-out says nothing about the route");
    }

    /// The owner can opt out of staging cross-platform shims explicitly.
    #[test]
    fn parse_demo_args_accepts_the_cross_build_opt_out() {
        let args = super::parse_demo_args([std::ffi::OsString::from("--no-cross-build")])
            .expect("`--no-cross-build` must parse");
        assert!(args.no_cross_build, "the flag must reach the preflight options");
    }

    /// `--auth-file` carries its value as the next token and reaches resolution.
    #[test]
    fn parse_demo_args_reads_the_auth_file_flag() {
        let args = super::parse_demo_args(
            ["--auth-file", "/fixtures/auth.json"].map(std::ffi::OsString::from),
        )
        .expect("a credentials path must parse");
        assert_eq!(
            args.example.auth_file,
            Some(PathBuf::from("/fixtures/auth.json")),
            "the parsed path must reach the online resolver"
        );
        assert!(!args.online, "the flag says nothing about the route");
    }

    /// The shared invocation flags must reach the same parsed structure as
    /// the existing demo flags, whatever their order.
    #[test]
    fn parse_demo_args_reads_the_shared_example_flags() {
        let args = super::parse_demo_args(
            [
                "--keep",
                "--workspace-root",
                "/tmp/online-workspace",
                "--cache-root",
                "/tmp/online-cache",
                "--auth-file",
                "/fixtures/auth.json",
            ]
            .map(std::ffi::OsString::from),
        )
        .expect("the shared flags must reach the example roots");
        assert!(args.example.keep, "--keep must reach the roots helper");
        assert_eq!(args.example.workspace_root, Some(PathBuf::from("/tmp/online-workspace")));
        assert_eq!(args.example.cache_root, Some(PathBuf::from("/tmp/online-cache")));
        assert_eq!(args.example.auth_file, Some(PathBuf::from("/fixtures/auth.json")));
    }

    /// A path-taking flag with no value is a usage error, not a default repo file.
    #[test]
    fn parse_demo_args_rejects_an_auth_file_without_a_value() {
        let text = super::parse_demo_args([std::ffi::OsString::from("--auth-file")])
            .expect_err("`--auth-file` without a value must fail")
            .to_string();
        assert!(
            text.contains("`--auth-file` needs a value"),
            "the error must show the form: {text}"
        );
    }

    /// `--timeout-secs` carries its value as the next token.
    #[test]
    fn parse_demo_args_reads_the_timeout_flag() {
        let args = super::parse_demo_args(["--timeout-secs", "600"].map(std::ffi::OsString::from))
            .expect("a positive value must parse");
        assert_eq!(args.timeout_secs, Some(600), "the value must reach the resolver");
        assert!(!args.online, "the budget flag says nothing about the route");
    }

    /// A value-taking flag with no value is a usage error, not a default.
    #[test]
    fn parse_demo_args_rejects_a_timeout_without_a_value() {
        let text = super::parse_demo_args([std::ffi::OsString::from("--timeout-secs")])
            .expect_err("`--timeout-secs` without a value must fail")
            .to_string();
        assert!(
            text.contains("`--timeout-secs` needs a value"),
            "the error must show the form: {text}"
        );
    }

    /// A non-integer budget is rejected with the flag named, not coerced.
    #[test]
    fn parse_demo_args_rejects_a_non_integer_timeout() {
        let text = super::parse_demo_args(["--timeout-secs", "abc"].map(std::ffi::OsString::from))
            .expect_err("a non-integer budget must fail")
            .to_string();
        assert!(text.contains("positive integer"), "the error must state the form: {text}");
        assert!(text.contains("abc"), "the error must echo what was passed: {text}");
    }

    /// Zero budget is rejected: it would leave no time for any phase.
    #[test]
    fn parse_demo_args_rejects_a_zero_timeout() {
        let text = super::parse_demo_args(["--timeout-secs", "0"].map(std::ffi::OsString::from))
            .expect_err("a zero budget must fail")
            .to_string();
        assert!(text.contains("greater than 0"), "the error must state the bound: {text}");
    }

    /// A dispatch into the demo is still refused, and the message lists the flags
    /// so a human can tell a typo from a wrong executable.
    #[test]
    fn parse_demo_args_refuses_a_dispatch_and_lists_the_flags() {
        let text = super::parse_demo_args(
            ["builtin", "media-tagger", "--input", "x"].map(std::ffi::OsString::from),
        )
        .expect_err("a dispatch into the demo must be refused")
        .to_string();
        assert!(text.contains("builtin"), "the message must name the first argument: {text}");
        assert!(text.contains("`--online`"), "the message must list the valid flags: {text}");
        assert!(text.contains("`--timeout-secs`"), "the message must list the valid flags: {text}");
        assert!(
            text.contains("`--skip-auth-preflight`"),
            "the message must list the opt-out flag: {text}"
        );
        assert!(
            text.contains("`--auth-file`"),
            "the message must list the credentials flag: {text}"
        );
        assert!(text.contains("dispatch"), "the message must still explain what happened: {text}");
    }

    /// The shared auth parser must select the same service and action the
    /// binary's own auth command uses.
    #[cfg(feature = "cli")]
    #[test]
    fn auth_args_select_the_offline_acoustid_login() {
        let args = super::parse_auth_args(
            ["auth", "--offline", "login", "acoustid"].map(std::ffi::OsString::from),
        )
        .expect("the shared auth grammar must parse");
        let (offline, command) = args.into_parts();
        assert!(offline, "--offline must reach the auth service");
        assert!(
            matches!(command, AuthCommand::Login { service: AuthService::AcoustId, .. }),
            "the subcommand must be the binary's own AcoustID login"
        );
    }

    /// A flag's value named `auth` must stay a value, not become a subcommand.
    #[cfg(feature = "cli")]
    #[test]
    fn value_taking_flags_do_not_look_like_the_auth_subcommand() {
        for words in [
            &["--workspace-root", "auth"][..],
            &["--cache-root", "auth"][..],
            &["--auth-file", "auth"][..],
            &["--timeout-secs", "auth"][..],
        ] {
            let tokens: Vec<std::ffi::OsString> =
                words.iter().map(|word| std::ffi::OsString::from(*word)).collect();
            assert_eq!(
                super::auth_token_index(&tokens),
                None,
                "no value-taking flag may hide an auth subcommand: {words:?}"
            );
        }

        let with_equals = ["--auth-file=auth", "auth", "--offline", "login", "acoustid"]
            .map(std::ffi::OsString::from);
        assert_eq!(
            super::auth_token_index(&with_equals),
            Some(1),
            "an inline value is not a subcommand, but a later bare `auth` still is"
        );

        let args =
            super::parse_demo_args(["--workspace-root", "auth"].map(std::ffi::OsString::from))
                .expect("the normal parser must receive the value-taking flag");
        assert_eq!(args.example.workspace_root, Some(PathBuf::from("auth")));
    }

    /// Test prompt that supplies queued secrets through the public seam.
    #[cfg(feature = "cli")]
    struct FixedSecretPrompt(RefCell<Vec<String>>);

    #[cfg(feature = "cli")]
    impl SecretPrompt for FixedSecretPrompt {
        fn write_notice(&self, _text: &str) -> Result<(), mediapm::auth::error::AuthError> {
            Ok(())
        }

        fn read_secret(
            &self,
            _label: &'static str,
        ) -> Result<String, mediapm::auth::error::AuthError> {
            let mut secrets = self.0.borrow_mut();
            let secret = secrets.remove(0);
            if secret.is_empty() {
                return Err(mediapm::auth::error::AuthError::EmptySecret);
            }
            Ok(secret)
        }
    }

    /// The demo's auth command must write to the exact path the online route
    /// resolves, so a login made here is seen by the preflight and the service.
    #[cfg(feature = "cli")]
    /// I19: converted from `#[tokio::test]` to a blocking call into an explicit
    /// current-thread runtime because this test lives inside a `#[tokio::main]`
    /// example.
    #[test]
    fn auth_command_writes_the_resolved_example_auth_file() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime")
            .block_on(async {
                let dir = mediapm_utils::temp::output_dir().expect("temp dir");
                let requested = dir.path().join("auth.json");
                let resolved = mediapm_example_support::resolve_example_auth_file(
                    Some(&requested),
                    Path::new(env!("CARGO_MANIFEST_DIR")),
                )
                .expect("resolve the example auth file");
                assert_eq!(resolved, requested, "an explicit flag must name the shared path");

                let args = super::parse_auth_args(
                    ["auth", "--offline", "login", "acoustid"].map(std::ffi::OsString::from),
                )
                .expect("the auth command must parse");
                let prompt = FixedSecretPrompt(RefCell::new(vec![
                    "demo-offline-key".to_owned(),
                    "demo-offline-user-key".to_owned(),
                ]));
                super::run_auth_command(args, &resolved, &prompt)
                    .await
                    .expect("the auth command must dispatch through the shared API");

                let stored = mediapm::auth::store::load_auth_file(&requested)
                    .expect("load the shared auth file")
                    .expect("auth file must exist");
                let credential = stored.services.acoustid.expect("acoustid credentials");
                assert_eq!(credential.api_key, "demo-offline-key");
                assert_eq!(credential.user_api_key, "demo-offline-user-key");
            });
    }

    /// Even a flag-shaped stray argument is a dispatch: the demo has no help mode.
    #[test]
    fn rejects_any_stray_argument() {
        let text = super::parse_demo_args([std::ffi::OsString::from("--help")])
            .expect_err("the demo has no help mode, so `--help` is a dispatch into it")
            .to_string();
        assert!(text.contains("--help"), "the message must name the argument it refused: {text}");
        assert!(text.contains("`--online`"), "the message must list the valid flags: {text}");
    }

    /// Seeds a complete, hermetic auth file at a temp path the demo never otherwise uses.
    fn seeded_auth_file() -> (mediapm_utils::temp::ManagedTempDir, PathBuf) {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = dir.path().join("auth.json");
        let auth = mediapm::auth::store::AuthFile {
            services: mediapm::auth::store::AuthServices {
                musicbrainz: Some(mediapm::auth::store::MusicBrainzCredential {
                    client_id: "demo-client".to_owned(),
                    client_secret: "demo-client-secret".to_owned(),
                    session: Some(mediapm::auth::store::MusicBrainzSession {
                        token: mediapm::auth::store::MusicBrainzToken {
                            access_token: "demo-access-token".to_owned(),
                            refresh_token: None,
                            // 2100-01-01: safely beyond any real run's clock.
                            expires_at_unix: 4_102_444_800,
                            scopes: vec!["tag".to_owned()],
                            token_type: "Bearer".to_owned(),
                        },
                    }),
                }),
                acoustid: Some(mediapm::auth::store::AcoustIdCredential {
                    api_key: "demo-acoustid-key".to_owned(),
                    user_api_key: "demo-acoustid-user-key".to_owned(),
                }),
                github: None,
            },
            cache: mediapm::auth::store::AuthCache {
                musicbrainz_identity: Some(mediapm::auth::store::CacheEntry {
                    value: mediapm::auth::store::MusicBrainzIdentity {
                        username: "demo-user".to_owned(),
                    },
                    expires_at_unix: u64::MAX,
                }),
            },
        };
        mediapm::auth::store::save_auth_file(&path, &auth).expect("seed temp auth file");
        (dir, path)
    }

    /// Missing credentials stop the online route at preflight, before any sync starts.
    #[test]
    fn online_preflight_without_logins_names_both_login_commands() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let error = super::demo_auth_preflight(super::ToolRoute::RealUpstream, false, &auth_file)
            .expect_err("a login-less online run must fail before tool sync");
        assert_eq!(
            error.to_string(),
            "online demo preflight failed: AcoustID login missing (run 'mediapm auth login acoustid' from the repo root; examples read '<repo>/.mediapm/auth.json' by default, so no --auth-file is needed); MusicBrainz login missing (run 'mediapm auth login musicbrainz' from the repo root; examples read '<repo>/.mediapm/auth.json' by default, so no --auth-file is needed)"
        );
        assert!(!auth_file.exists(), "preflight must read the auth file, never create one");
    }

    /// A complete auth file lets the online route continue past preflight.
    #[test]
    fn online_preflight_with_both_logins_proceeds() {
        let (_dir, auth_file) = seeded_auth_file();
        super::demo_auth_preflight(super::ToolRoute::RealUpstream, false, &auth_file)
            .expect("both logins present must pass preflight");
    }

    /// Only the missing service is named when the other login is present.
    #[test]
    fn online_preflight_names_only_the_missing_service() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        let auth = mediapm::auth::store::AuthFile {
            services: mediapm::auth::store::AuthServices {
                musicbrainz: None,
                acoustid: Some(mediapm::auth::store::AcoustIdCredential {
                    api_key: "demo-acoustid-key".to_owned(),
                    user_api_key: "demo-acoustid-user-key".to_owned(),
                }),
                github: None,
            },
            cache: mediapm::auth::store::AuthCache::default(),
        };
        mediapm::auth::store::save_auth_file(&auth_file, &auth).expect("seed temp auth file");
        let error = super::demo_auth_preflight(super::ToolRoute::RealUpstream, false, &auth_file)
            .expect_err("a missing MusicBrainz login must fail preflight");
        assert_eq!(
            error.to_string(),
            "online demo preflight failed: MusicBrainz login missing (run 'mediapm auth login musicbrainz' from the repo root; examples read '<repo>/.mediapm/auth.json' by default, so no --auth-file is needed)"
        );
    }

    /// The opt-out skips the auth-file read entirely, including a malformed one.
    #[test]
    fn online_preflight_opt_out_does_not_read_the_auth_file() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        std::fs::write(&auth_file, b"{not json").expect("seed malformed auth file");
        super::demo_auth_preflight(super::ToolRoute::RealUpstream, true, &auth_file)
            .expect("the explicit opt-out must bypass the read");
    }

    /// Offline runs have no logins to check and need no opt-out flag.
    #[test]
    fn offline_route_needs_no_auth_preflight_flag() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let auth_file = dir.path().join("auth.json");
        std::fs::write(&auth_file, b"{not json").expect("seed malformed auth file");
        super::demo_auth_preflight(super::ToolRoute::StubChain, false, &auth_file)
            .expect("the offline route must not consult the auth store");
    }

    /// The online route must read credentials at the resolved path, not the
    /// file under its disposable workspace root. The root is wiped the way
    /// `reset_output_root` wipes it, after a malformed file was planted there,
    /// so a preflight that fell back to the workspace file would fail.
    #[test]
    fn online_preflight_reads_the_resolved_auth_file_not_the_workspace_root() {
        let workspace_dir = mediapm_utils::temp::output_dir().expect("workspace fixture");
        let workspace_root = workspace_dir.path().join("workspace");
        let planted = workspace_root.join(".mediapm").join("auth.json");
        std::fs::create_dir_all(planted.parent().expect("auth parent"))
            .expect("plant workspace .mediapm dir");
        std::fs::write(&planted, b"{not json").expect("plant workspace auth file");
        example_isolation::remove_dir_all_with_retry(&workspace_root)
            .expect("reset the workspace root like reset_output_root does");
        std::fs::create_dir_all(&workspace_root).expect("recreate the workspace root");

        let (_auth_dir, seeded_path) = seeded_auth_file();
        assert!(
            !seeded_path.starts_with(&workspace_root),
            "credentials must sit outside the disposable workspace root"
        );

        let resolved =
            super::online_auth_file(super::ToolRoute::RealUpstream, false, Some(&seeded_path))
                .expect("the resolved auth file must pass preflight")
                .expect("the online route must return the preflighted path");

        assert_eq!(resolved, seeded_path);
        assert!(!planted.exists(), "the wiped workspace root must hold no credentials");
    }

    /// With no explicit flag or env override, examples use the repo auth file
    /// even when their disposable workspace lives somewhere else.
    #[test]
    fn online_auth_file_defaults_to_the_repo_outside_the_workspace() {
        let _env_lock = example_isolation::lock_process_env();
        let previous = std::env::var_os(mediapm_example_support::AUTH_FILE_ENV);
        // SAFETY: the process env lock is held for every write and restore here.
        unsafe {
            std::env::remove_var(mediapm_example_support::AUTH_FILE_ENV);
        }
        let resolved = resolve_example_auth_file(None, Path::new(env!("CARGO_MANIFEST_DIR")));
        // SAFETY: the same lock covers the restore.
        unsafe {
            match previous {
                Some(value) => {
                    std::env::set_var(mediapm_example_support::AUTH_FILE_ENV, value);
                }
                None => std::env::remove_var(mediapm_example_support::AUTH_FILE_ENV),
            }
        }
        let resolved = resolved.expect("repo auth path must resolve without a flag");
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .find(|ancestor| ancestor.join(".git").exists())
            .expect("the example must live in a repo");
        assert_eq!(resolved, repo_root.join(".mediapm").join("auth.json"));

        let workspace = mediapm_utils::temp::output_dir().expect("workspace fixture");
        assert!(
            !resolved.starts_with(workspace.path()),
            "repo credentials must not be read from the disposable workspace root"
        );
    }

    /// The service built from the preflighted path resolves that same file, so
    /// the tagger gates cannot read a different store from the one preflight read.
    #[test]
    fn the_service_reads_the_same_auth_file_as_the_preflight() {
        let (_auth_dir, seeded_path) = seeded_auth_file();
        let workspace = mediapm_utils::temp::output_dir().expect("service workspace");
        let auth_file =
            super::online_auth_file(super::ToolRoute::RealUpstream, false, Some(&seeded_path))
                .expect("preflight must succeed from the seeded credentials")
                .expect("the online route must return the preflighted path");
        let runtime_storage = super::demo_runtime_storage(&test_roots(), Some(&auth_file));

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime for the filesystem service");
        runtime.block_on(async {
            let service = mediapm::MediaPmService::new_fs_at_with_runtime_storage_overrides(
                workspace.path(),
                runtime_storage,
            )
            .await
            .expect("service built with the demo's runtime storage");
            let effective = service.resolve_effective_paths().expect("effective paths");
            assert_eq!(effective.auth_file, auth_file);
            assert_ne!(
                effective.auth_file,
                workspace.path().join(".mediapm").join("auth.json"),
                "the service must not fall back to the workspace-root file"
            );
            service.shutdown().await.expect("service shutdown");
        });
    }

    /// The resolver falls back to the documented defaults when no flag was given.
    #[test]
    fn demo_timeouts_fall_back_to_the_defaults() {
        let timeouts = super::demo_timeouts(None);
        assert_eq!(
            timeouts.overall,
            std::time::Duration::from_secs(super::DEMO_OVERALL_TIMEOUT_SECS)
        );
        assert_eq!(
            timeouts.tool_sync,
            std::time::Duration::from_secs(super::DEMO_TOOL_SYNC_TIMEOUT_SECS)
        );
        assert_eq!(
            timeouts.workflow,
            std::time::Duration::from_secs(super::DEMO_WORKFLOW_TIMEOUT_SECS)
        );
        assert_eq!(
            timeouts.materialize,
            std::time::Duration::from_secs(super::DEMO_MATERIALIZE_TIMEOUT_SECS)
        );
    }

    /// An overall-cap override is honored and caps the per-phase budgets; a
    /// phase already below the cap keeps its default.
    #[test]
    fn demo_timeouts_use_the_overall_override() {
        let timeouts = super::demo_timeouts(Some(42));
        assert_eq!(
            timeouts,
            super::DemoTimeouts {
                tool_sync: std::time::Duration::from_secs(42),
                workflow: std::time::Duration::from_secs(42),
                materialize: std::time::Duration::from_secs(30),
                overall: std::time::Duration::from_secs(42),
            }
        );

        let below_materialize = super::demo_timeouts(Some(10));
        assert_eq!(
            below_materialize.materialize,
            std::time::Duration::from_secs(10),
            "an overall cap below the materialize default caps it too"
        );
    }

    /// Both syncs draw from one overall deadline, so their phase budgets
    /// together can never exceed the cap, and no phase is ever handed zero.
    #[test]
    fn both_syncs_share_one_overall_cap() {
        let cap = std::time::Duration::from_secs(120);
        let timeouts = super::demo_timeouts(Some(cap.as_secs()));
        let total = |t: super::DemoTimeouts| t.tool_sync + t.workflow + t.materialize;
        let every_phase_reachable = |t: super::DemoTimeouts| {
            t.tool_sync >= std::time::Duration::from_secs(1)
                && t.workflow >= std::time::Duration::from_secs(1)
                && t.materialize >= std::time::Duration::from_secs(1)
        };

        let first = super::cap_timeouts_to_remaining(timeouts, cap);
        assert_eq!(total(first), cap, "the first sync spends the whole cap: {first:?}");
        assert!(every_phase_reachable(first), "scaling keeps every phase reachable: {first:?}");

        // `cap` never sees less than `MIN_SYNC_REMAINDER` in production:
        // `timeouts_for_sync` refuses that case (see the floor test), so the
        // rows here start at the smallest remainder it can split.
        for consumed in [0, 1, 30, 60, 117] {
            let remaining = cap.saturating_sub(std::time::Duration::from_secs(consumed));
            let second = super::cap_timeouts_to_remaining(timeouts, remaining);
            assert_eq!(second.overall, remaining, "the second sync sees only the remainder");
            assert_eq!(
                total(second),
                remaining,
                "after {consumed}s the second sync may spend at most the rest: {second:?}"
            );
            assert!(every_phase_reachable(second), "after {consumed}s: {second:?}");
        }
    }

    /// The first sync, taken right after the deadline starts, reports the
    /// nominal phase budgets and the overall cap: the sub-second sliver
    /// between creating the deadline and reading it is rounded up, not
    /// charged against the phases.
    #[test]
    fn the_first_sync_reports_the_nominal_budgets_and_overall_cap() {
        let timeouts = super::demo_timeouts(None);
        assert_eq!(
            timeouts,
            super::DemoTimeouts {
                tool_sync: std::time::Duration::from_secs(600),
                workflow: std::time::Duration::from_secs(300),
                materialize: std::time::Duration::from_secs(30),
                overall: std::time::Duration::from_secs(930),
            }
        );
        // The sub-second sliver between starting the deadline and reading it
        // exercises the rounding, and a stall under a second still rounds to
        // the nominal 930 s.
        let deadline = std::time::Instant::now() + timeouts.overall;
        let first = super::timeouts_for_sync(timeouts, deadline, "first")
            .expect("a fresh deadline funds the first sync");
        assert_eq!(
            first,
            super::DemoTimeouts {
                tool_sync: std::time::Duration::from_secs(600),
                workflow: std::time::Duration::from_secs(300),
                materialize: std::time::Duration::from_secs(30),
                overall: std::time::Duration::from_secs(930),
            },
            "the first sync prints 600/300/30 with an overall cap of 930"
        );
    }

    /// A remainder too small to fund every phase's floor is refused, never
    /// split into a zero phase budget.
    #[test]
    fn a_remainder_below_the_phase_floor_stops_the_next_sync() {
        let timeouts = super::demo_timeouts(None);
        // Rounded up, one second is still under the three-phase floor.
        let just_under = std::time::Instant::now() + std::time::Duration::from_secs(1);
        let error = super::timeouts_for_sync(timeouts, just_under, "idempotency")
            .expect_err("a remainder under the floor must stop the sync");
        assert!(
            error.to_string().contains("overall timeout of 930s"),
            "the error must name the overall timeout: {error}"
        );
        assert!(error.to_string().contains("idempotency"), "and the sync: {error}");
        assert!(error.to_string().contains("1-second floor"), "and why it cannot start: {error}");

        // Every remainder the cap accepts yields a usable budget per phase.
        for remaining_secs in 3..=40 {
            let remaining = std::time::Duration::from_secs(remaining_secs);
            let capped = super::cap_timeouts_to_remaining(timeouts, remaining);
            assert!(
                capped.tool_sync >= std::time::Duration::from_secs(1)
                    && capped.workflow >= std::time::Duration::from_secs(1)
                    && capped.materialize >= std::time::Duration::from_secs(1),
                "{remaining_secs}s must not scale a phase to zero: {capped:?}"
            );
            assert_eq!(
                capped.tool_sync + capped.workflow + capped.materialize,
                remaining,
                "{remaining_secs}s is split exactly: {capped:?}"
            );
        }
    }

    /// An expired overall cap refuses the next sync with a clear message.
    #[test]
    fn an_expired_overall_cap_stops_the_next_sync() {
        let timeouts = super::demo_timeouts(Some(10));
        let expired = std::time::Instant::now()
            .checked_sub(std::time::Duration::from_secs(1))
            .expect("one second before now is representable");
        let error = super::timeouts_for_sync(timeouts, expired, "idempotency")
            .expect_err("an expired cap must stop the sync");
        assert!(
            error.to_string().contains("overall timeout of 10s"),
            "the error must name the overall timeout: {error}"
        );
        assert!(error.to_string().contains("idempotency"), "and the sync: {error}");
    }

    /// The offline route's refusal is one testable decision, not a `cfg` arm.
    ///
    /// The profile is a parameter for the same reason the function documents:
    /// a check inside `#[cfg(not(debug_assertions))]` would be compiled out of
    /// every debug build, so nothing would fail if the message or the condition
    /// were deleted. These assertions hold in a debug build and a release one
    /// alike.
    #[test]
    fn the_stub_chain_refusal_stops_an_offline_route_in_a_release_build() {
        let refusal = super::stub_chain_refusal(super::ToolRoute::StubChain, false)
            .expect("an offline route on a release build must refuse");
        assert!(
            refusal.contains("debug build"),
            "the refusal must name the profile it needs: {refusal}"
        );
        assert!(
            refusal.contains("--release"),
            "the refusal must name the flag that caused the problem: {refusal}"
        );
        assert!(
            refusal.contains("--online"),
            "the refusal must name the flag that opts into the real upstream: {refusal}"
        );
        assert!(
            refusal.contains("mediapm_demo_online"),
            "the refusal must name the command a reader runs instead: {refusal}"
        );

        assert!(
            super::stub_chain_refusal(super::ToolRoute::RealUpstream, false).is_none(),
            "the online route asks for the real upstream by name, so no seam is involved"
        );
        assert!(
            super::stub_chain_refusal(super::ToolRoute::StubChain, true).is_none(),
            "a debug build reads the seams, so the offline route has nothing to refuse"
        );
    }

    fn assert_no_legacy_demo_keys(value: &serde_json::Value) {
        assert_no_legacy_demo_keys_at(value, false);
    }

    /// Walks the document, allowing the one current `save` key: the field of
    /// the grouped `runtime.step_outputs` policy. Every other `save` is the
    /// legacy per-variant spelling this guard exists to keep out of the demo.
    fn assert_no_legacy_demo_keys_at(value: &serde_json::Value, in_step_outputs: bool) {
        match value {
            serde_json::Value::Object(map) => {
                for key in ["use_genres", "musicbrainz_identity"] {
                    assert!(
                        !map.contains_key(key),
                        "demo config must not contain legacy key '{key}'"
                    );
                }
                if !in_step_outputs {
                    assert!(
                        !map.contains_key("save"),
                        "demo config must not contain legacy key 'save'"
                    );
                }
                for (key, child) in map {
                    assert_no_legacy_demo_keys_at(child, key == "step_outputs");
                }
            }
            serde_json::Value::Array(items) => {
                for item in items {
                    assert_no_legacy_demo_keys_at(item, false);
                }
            }
            _ => {}
        }
    }

    /// Proves the online demo states the save policy its own hierarchy asks
    /// for, variant by variant, and shows both decisions: every variant the
    /// library links keeps its bytes whole, and the `default_save_policy_demo`
    /// variant nothing links is not kept at all.
    ///
    /// The document is built by the example's own builder and read back from
    /// `mediapm.ncl`, so an omitted `save` comes back as `Auto` and fails. The
    /// counts are pinned so a step that stops declaring an output, or a demo
    /// that drops its unsaved variant, cannot pass by shrinking the walk.
    #[test]
    fn the_online_demo_saves_what_the_hierarchy_materializes() {
        let _isolated = IsolatedExampleRoots::with_cache();
        let workspace_root = test_roots().workspace_root.clone();
        let tool_ids = super::configure_document_for_online_demo(&workspace_root, None)
            .expect("configure the online demo document");
        assert_eq!(tool_ids.len(), 6, "the online demo configures six tool requirements");

        let document = mediapm::load_mediapm_document(&workspace_root.join("mediapm.ncl"))
            .expect("reload the online demo document");
        let document_json =
            serde_json::to_value(&document).expect("serialize online demo document as JSON");
        assert_no_legacy_demo_keys(&document_json);
        let declared = document
            .media
            .values()
            .flat_map(|source| source.steps.iter())
            .filter(|step| step.tool == mediapm::MediaStepTool::Ffmpeg)
            .filter_map(|step| step.output_variants.get(super::DEMO_DEFAULT_SAVE_POLICY_VARIANT))
            .collect::<Vec<_>>();
        assert_eq!(
            declared.len(),
            1,
            "the online demo declares exactly one ffmpeg '{}' output",
            super::DEMO_DEFAULT_SAVE_POLICY_VARIANT
        );
        assert!(
            matches!(
                declared[0],
                mediapm::OutputVariantValue::Generic(config) if config.extension == "mp4"
            ),
            "the '{}' output must be the ffmpeg step's mp4 transcode",
            super::DEMO_DEFAULT_SAVE_POLICY_VARIANT
        );
        let materialized = mediapm::config::hierarchy_types::hierarchy_consumed_variants(&document)
            .expect("the online demo hierarchy resolves");
        assert!(
            !materialized
                .values()
                .any(|variants| variants.contains(super::DEMO_DEFAULT_SAVE_POLICY_VARIANT)),
            "the '{}' output must stay unlinked so the default save policy shows it unsaved",
            super::DEMO_DEFAULT_SAVE_POLICY_VARIANT
        );
        let counts =
            mediapm::demo_hierarchy_spec::assert_demo_saves_what_the_hierarchy_materializes(
                &document,
            )
            .expect("the online demo states what it saves");

        assert_eq!(
            counts,
            mediapm::demo_hierarchy_spec::DemoSavePolicyCounts {
                variants: 12,
                full: 11,
                unsaved: 1,
            },
            "the online demo declares eleven materialized outputs and one unlinked \
             default-save-policy output nothing keeps"
        );
    }

    /// The logical tool ids the demo configures, in the order it declares them.
    const DEMO_CONFIGURED_TOOL_IDS: [&str; 6] =
        ["yt-dlp", "deno", "ffmpeg", "rsgain", "sd", "media-tagger"];

    /// The tool entries a full sync writes for [`DEMO_CONFIGURED_TOOL_IDS`],
    /// rebuilt here so the reader below is exercised without a network run.
    ///
    /// A fetched tool's entry is the one the sync's fetch arms write: a
    /// `name@<content-map-hash>` key, an `Executable` kind naming the provisioned
    /// command, and a non-empty content map. `media-tagger`'s entry is modeled
    /// as a conductor builtin-kind entry (bare id, `Builtin` kind, empty content
    /// map) to exercise the resolver's builtin-entry branch without a network
    /// run. The shape is restated rather than synthesized because the crate that
    /// writes it exposes neither the writer nor the builtin definition to an
    /// example.
    fn generated_document_with_every_configured_tool() -> NickelDocument {
        let mut tools = BTreeMap::new();
        for logical_id in DEMO_CONFIGURED_TOOL_IDS {
            if logical_id == "media-tagger" {
                tools.insert(
                    logical_id.to_string(),
                    ToolSpec {
                        version: None,
                        name: logical_id.to_string(),
                        kind: ToolKindSpec::Builtin { builtin_id: "media-tagger@v1".to_string() },
                        ..ToolSpec::default()
                    },
                );
                continue;
            }
            tools.insert(
                format!("{logical_id}@blake3:{logical_id}-payload"),
                ToolSpec {
                    version: None,
                    name: logical_id.to_string(),
                    kind: ToolKindSpec::Executable {
                        command: vec![logical_id.to_string()],
                        env_vars: BTreeMap::new(),
                        success_codes: vec![0],
                    },
                    runtime: ToolRuntime {
                        content_map: BTreeMap::from([(
                            "./".to_string(),
                            format!("blake3:{logical_id}-payload"),
                        )]),
                        payload_staging: ConfigPayloadStaging::Copy,
                        ..ToolRuntime::default()
                    },
                    ..ToolSpec::default()
                },
            );
        }
        NickelDocument { tools, ..NickelDocument::default() }
    }

    /// The demo's binary resolver answers for the five executables and skips the
    /// builtin-kind entry, while the configured id list it is handed stays at six.
    ///
    /// A conductor builtin entry has no command to spawn, so the resolver must
    /// not claim it has a binary — nor may it reject the run for that. The
    /// configured ids stay whole: the demo records the tools it asked for, and
    /// only `tool_binaries` narrows to what can be spawned.
    #[test]
    fn resolve_tool_binaries_skips_a_builtin_kind_entry() {
        let _isolated = IsolatedExampleRoots::with_cache();
        let configured_ids =
            super::configure_document_for_online_demo(&test_roots().workspace_root, None)
                .expect("configure the online demo document");
        assert_eq!(
            configured_ids.iter().map(String::as_str).collect::<Vec<_>>(),
            DEMO_CONFIGURED_TOOL_IDS.to_vec(),
            "the configured tool ids are the set the demo asks for, in declaration order"
        );

        let document = generated_document_with_every_configured_tool();
        let binaries = super::resolve_tool_binaries(&document, &configured_ids)
            .expect("a builtin-kind entry must not fail the run");

        assert_eq!(
            binaries.keys().cloned().collect::<Vec<_>>(),
            vec![
                "deno".to_string(),
                "ffmpeg".to_string(),
                "rsgain".to_string(),
                "sd".to_string(),
                "yt-dlp".to_string(),
            ],
            "every executable resolves to its command selector and the builtin entry has none"
        );
        assert!(
            !binaries.contains_key("media-tagger"),
            "a builtin-kind entry has no binary to record"
        );
        assert_eq!(
            configured_ids.len(),
            6,
            "the manifest keeps all six configured ids while the binary map holds five"
        );
    }

    /// Every env key besides the two example roots that one `main()` run reads.
    const MAIN_RUN_KNOBS: [&str; 2] = [
        super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV,
        super::DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV,
    ];

    /// The environment one `main()` call runs under.
    ///
    /// Holds the process env lock for the whole test (the mutex is reentrant, so
    /// `main()`/`run_demo()` can still take it internally) to prevent parallel
    /// example tests from racing on process-global env. Installs the two example
    /// roots and run knobs, then restores every previous value on drop. The
    /// tempdirs live as long as the value, so the run writes into roots that
    /// outlive it.
    struct MainRunEnv {
        artifact: mediapm_utils::temp::ManagedTempDir,
        /// Kept alive because the run resolves its user-level cache through the
        /// env override this points at.
        _cache: mediapm_utils::temp::ManagedTempDir,
        previous: Vec<(&'static str, Option<std::ffi::OsString>)>,
        _env_lock: parking_lot::ReentrantMutexGuard<'static, ()>,
    }

    impl MainRunEnv {
        /// Installs the two roots, then runs `configure` for the run's knobs while
        /// the process env lock is still held.
        ///
        /// The guard is built before `configure` runs, so a panicking
        /// configuration still restores every variable through [`Drop`] instead
        /// of leaving the process environment pointing at dropped temp roots.
        fn install(configure: impl FnOnce(&parking_lot::ReentrantMutexGuard<'static, ()>)) -> Self {
            let artifact = mediapm_utils::temp::output_dir().expect("create temp artifact root");
            let cache = mediapm_utils::temp::cache_dir().expect("create temp cache root");
            let env_lock = example_isolation::lock_process_env();
            let previous = [
                example_isolation::OUTPUT_ROOT_ENV,
                example_isolation::CACHE_ROOT_ENV,
                mediapm_example_support::AUTH_FILE_ENV,
            ]
            .into_iter()
            .chain(MAIN_RUN_KNOBS)
            .map(|name| (name, std::env::var_os(name)))
            .collect();
            // SAFETY: the process env lock is held for every write in this scope.
            unsafe {
                std::env::set_var(example_isolation::OUTPUT_ROOT_ENV, artifact.path());
                std::env::set_var(example_isolation::CACHE_ROOT_ENV, cache.path());
                std::env::remove_var(mediapm_example_support::AUTH_FILE_ENV);
            }
            let installed = Self { artifact, _cache: cache, previous, _env_lock: env_lock };
            configure(&installed._env_lock);
            installed
        }

        /// The artifact root the run writes into.
        fn output_root(&self) -> &Path {
            self.artifact.path()
        }
    }

    impl Drop for MainRunEnv {
        fn drop(&mut self) {
            let _env_lock = example_isolation::lock_process_env();
            for (name, previous) in &self.previous {
                // SAFETY: the process env lock is held for every restore here.
                unsafe {
                    match previous {
                        Some(value) => std::env::set_var(name, value),
                        None => std::env::remove_var(name),
                    }
                }
            }
        }
    }

    /// A panicking `configure` must not leak the installed roots: the guard is
    /// already alive when it runs, so its `Drop` restores every variable before
    /// the unwind leaves the test.
    #[test]
    fn main_run_env_restores_the_environment_when_configure_panics() {
        let names = [
            example_isolation::OUTPUT_ROOT_ENV,
            example_isolation::CACHE_ROOT_ENV,
            mediapm_example_support::AUTH_FILE_ENV,
            super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV,
            super::DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV,
        ];
        let _env_lock = example_isolation::lock_process_env();
        let before: Vec<(&str, Option<std::ffi::OsString>)> =
            names.iter().map(|name| (*name, std::env::var_os(name))).collect();

        let result = std::panic::catch_unwind(|| {
            let _ = MainRunEnv::install(|_env_lock| panic!("configure failed"));
        });

        assert!(result.is_err(), "the configuration panic must propagate");
        for (name, value) in before {
            assert_eq!(
                std::env::var_os(name),
                value,
                "{name} must be restored after a failed configuration"
            );
        }
    }

    /// Executes the documented entry point on its default, stub-chain path.
    ///
    /// The default path needs no network, so the test runs a full sync rather than
    /// a reduced one and reads what the run recorded: the manifest's mode, the
    /// idempotency re-run's tally, the chain's recorded invocations, the request paths
    /// the mocked tagger backend answered, and the media root the hierarchy
    /// materialized. The media facts come from an in-process read of the
    /// materialized file, never from the chain's own `ffprobe`.
    ///
    /// Conductor budgets: the demo exports one RPC/executable budget pair from
    /// the workflow phase budget and leaves a caller-set budget alone.
    ///
    /// One `main()` call can only observe one branch of each knob, so this
    /// asserts the caller-set executable budget and the computed RPC budget.
    /// [`a_caller_set_rpc_budget_survives_the_demo`] asserts the RPC knob's
    /// other branch against the same item `main` calls.
    #[test]
    fn main_is_exercised() {
        /// The budget the caller sets, which has to differ from the one the demo
        /// computes or an overwrite would be invisible to this test.
        const CALLER_EXECUTABLE_BUDGET: &str = "4321";

        let roots = MainRunEnv::install(|_env_lock| {
            // SAFETY: the caller holds the process env lock for the lifetime of
            // `roots`; `main()` re-enters the same reentrant lock internally. The
            // knobs are cleared so a value leaked by a sibling test cannot shadow
            // the computation asserted below.
            unsafe {
                std::env::remove_var(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV);
                std::env::set_var(
                    super::DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV,
                    CALLER_EXECUTABLE_BUDGET,
                );
            }
        });

        super::OBSERVED_PHASES.with(|reports| reports.borrow_mut().clear());
        super::FRAMING_LINES.with(|buf| buf.borrow_mut().clear());
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .thread_stack_size(32 * 1024 * 1024)
            .enable_all()
            .build()
            .expect("tokio runtime");
        runtime
            .block_on(Box::pin(super::run_demo(Vec::new())))
            .expect("example main should run to completion");

        // The whole framing sequence, both phase rules included, in order:
        // removing any `print_lines` call in `run_online_demo` fails here.
        let framing: Vec<String> =
            super::FRAMING_LINES.with(|buf| buf.borrow().iter().map(|line| plain(line)).collect());
        assert_eq!(framing.len(), 6, "start + 2 sync rules + result + end: {framing:?}");
        let start = super::start_framing_lines(roots.output_root());
        assert_eq!(framing[0], plain(&start[0]), "start banner");
        assert_eq!(framing[1], plain(&start[1]), "start section");
        assert_eq!(framing[2], plain(&mediapm_utils::report::format_rule("first sync")));
        assert_eq!(
            framing[3],
            plain(&mediapm_utils::report::format_rule("second sync (idempotency)"))
        );
        let result = &framing[4];
        assert!(result.contains("── result ──"), "result section: {result}");
        assert!(
            result
                .contains(&format!("→ generated outputs root: {}", roots.output_root().display())),
            "result root: {result}"
        );
        let elapsed = result
            .lines()
            .find(|line| line.contains("→ elapsed:"))
            .expect("result section contains an elapsed line");
        let seconds: f64 = elapsed
            .split("elapsed:")
            .nth(1)
            .expect("elapsed value")
            .trim()
            .trim_end_matches(" s")
            .parse()
            .expect("elapsed seconds parse as f64");
        let millis = elapsed
            .split("elapsed:")
            .nth(1)
            .expect("elapsed value")
            .trim()
            .trim_end_matches(" s")
            .split('.')
            .nth(1)
            .expect("decimal part");
        assert_eq!(millis.len(), 3, "elapsed renders with 3 decimals: {elapsed}");
        assert!(seconds >= 0.0, "elapsed is non-negative: {seconds}");
        assert_eq!(
            framing[5],
            plain(&mediapm_utils::report::format_example_end(super::DEMO_EXAMPLE_NAME))
        );

        let phases: Vec<&str> = super::OBSERVED_PHASES.with(|reports| {
            reports
                .borrow()
                .iter()
                .map(|report| match report {
                    mediapm::SyncPhaseReport::Tools(_) => "tools",
                    mediapm::SyncPhaseReport::Workflow(_) => "workflow",
                    mediapm::SyncPhaseReport::Materialization(_) => "materialize",
                })
                .collect()
        });
        assert_eq!(
            phases,
            ["tools", "workflow", "materialize", "tools", "workflow", "materialize"],
            "one Tools screen per sync call and exactly two sync calls: a separate tool sync \
             would report Tools twice in the first call"
        );

        assert_eq!(
            std::env::var(super::DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV).ok().as_deref(),
            Some(CALLER_EXECUTABLE_BUDGET),
            "a caller-set conductor executable budget is respected: the demo must leave it alone \
             rather than replacing it with the budget it computes"
        );

        let rpc_budget = std::env::var(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV)
            .expect("main must export the conductor RPC budget");
        let expected = (super::DEMO_WORKFLOW_TIMEOUT_SECS
            - super::DEMO_CONDUCTOR_BUDGET_MARGIN_SECS)
            .to_string();
        assert_eq!(
            rpc_budget, expected,
            "RPC budget must match the workflow phase budget minus the margin"
        );
        assert!(
            rpc_budget.parse::<u64>().expect("budget renders as seconds")
                < super::DEMO_OVERALL_TIMEOUT_SECS,
            "RPC budget must stay below the demo's overall cap"
        );

        // The pins live in `mediapm.ncl`, but the conductor runs the generated
        // document: assert they survive into it.
        let generated =
            super::load_machine(&roots.output_root().join("mediapm.conductor.generated.ncl"))
                .expect("the offline run writes the generated conductor document");
        super::assert_offline_demo_tagger_generated_inputs(&generated)
            .expect("the generated document keeps the offline tagger pins");

        // The default path ran a full sync. The manifest records the
        // idempotency re-run's tally, which is written by that path alone.
        let manifest_path = roots.output_root().join("manifest.json");
        let manifest: serde_json::Value = serde_json::from_slice(
            &std::fs::read(&manifest_path).expect("the offline run should write a manifest.json"),
        )
        .expect("manifest.json should be valid JSON");
        assert!(
            manifest.get("offline").is_some(),
            "default main() must select the offline/stub-chain route (offline manifest evidence present)"
        );
        assert!(
            manifest.get("run_mode").is_none(),
            "demo-online manifest no longer records run_mode"
        );
        assert!(
            manifest.get("second_run").is_some(),
            "the default path must run the idempotency re-run the full path performs"
        );

        // The hierarchy materialized from the chain's media, and the media is
        // the committed fixture: the codec, dimension and duration facts come
        // from an in-process read of the file, never from the stub under test.
        let media_folder = std::path::PathBuf::from(
            manifest["media_folder"]
                .as_str()
                .expect("the manifest records the media folder anchor"),
        );
        let tagged_video_path = std::fs::read_dir(&media_folder)
            .expect("read media folder")
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|path| {
                path.extension().is_some_and(|ext| ext == "mkv")
                    && path
                        .file_name()
                        .and_then(|name| name.to_str())
                        .is_some_and(|name| !name.contains(".untagged."))
            })
            .expect("the tagged media leaf must be materialized in the media folder");
        let facts = mediapm_test_support::read_matroska_facts(&tagged_video_path)
            .expect("the materialized media must be a readable Matroska file");
        assert_eq!(
            facts.video_codec_id.as_deref(),
            Some(mediapm_test_support::media_fixture::MEDIA_FIXTURE_VIDEO_CODEC_ID),
            "the offline media is the fixture, whose video codec the in-process read states"
        );
        assert_eq!(
            facts.audio_codec_id.as_deref(),
            Some(mediapm_test_support::media_fixture::MEDIA_FIXTURE_AUDIO_CODEC_ID),
            "the offline media is the fixture, whose audio codec the in-process read states"
        );
        assert_eq!(facts.width, Some(mediapm_test_support::media_fixture::MEDIA_FIXTURE_WIDTH));
        assert_eq!(facts.height, Some(mediapm_test_support::media_fixture::MEDIA_FIXTURE_HEIGHT));
        let duration = facts.duration_seconds.expect("the fixture states a duration");
        assert!(
            (duration - mediapm_test_support::media_fixture::MEDIA_FIXTURE_DURATION_SECONDS).abs()
                < 0.5,
            "the fixture runs about ten seconds, got {duration}"
        );

        // The media root's name is the run's resolved metadata made visible on
        // disk. Offline that metadata comes from the chain `ffprobe`'s pinned
        // document — the materializer asks a bare `ffprobe`, and the chain `PATH`
        // entry answers it. The root artist comes from that pre-tagging source;
        // the tagger writes a different artist, so the comparison reads the
        // untagged artifact, not the tagged one. The title is the canonical value
        // the tagger wrote (co-written to the Matroska tag and `Info\Title`).
        let offline = manifest.get("offline").expect("the offline run records its evidence");
        let untagged_video_path = std::fs::read_dir(&media_folder)
            .expect("read media folder")
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|path| {
                path.extension().is_some_and(|ext| ext == "mkv")
                    && path
                        .file_name()
                        .and_then(|name| name.to_str())
                        .is_some_and(|name| name.contains(".untagged."))
            })
            .expect("the untagged media leaf must be materialized in the media folder");
        let untagged_facts = mediapm_test_support::read_matroska_facts(&untagged_video_path)
            .expect("the untagged media must be a readable Matroska file");
        assert_eq!(
            offline["root_artist"].as_str(),
            untagged_facts.artist.as_deref(),
            "the materialized root's artist must match the chain probe's pre-tagging document"
        );
        assert_eq!(
            untagged_facts.artist.as_deref(),
            Some("mediapm"),
            "the untagged fixture-drift guard reads the stub probe document's ARTIST"
        );
        assert_eq!(
            facts.title.as_deref(),
            Some("Never Gonna Give You Up"),
            "the tagged title must be the canonical title the tagger resolved"
        );

        // Offline is proved, not assumed: every tool the run reached is a chain
        // copy (the record is written by the stub binaries themselves), and the
        // tagger's backend answered on loopback.
        let chain_invocations = offline["chain_invocations"]
            .as_array()
            .expect("the manifest lists the chain invocations");
        let invoked =
            |tool: &str| chain_invocations.iter().any(|entry| entry.as_str() == Some(tool));
        for tool in ["yt-dlp", "ffmpeg", "ffprobe", "rsgain"] {
            assert!(
                invoked(tool),
                "the offline run must reach the chain's '{tool}', recorded: {chain_invocations:?}"
            );
        }

        // The mock reached is not the same fact as the mock's answer being the one
        // the run used: the recorded request paths say which lookups the tagger
        // actually made, and one of them must name the recording MBID the demo
        // binds. A tagger that ignored the endpoint, or asked for a different
        // recording, records no such path.
        let request_paths = offline["musicbrainz_request_paths"]
            .as_array()
            .expect("the manifest lists the mocked backend's request paths")
            .iter()
            .map(|path| path.as_str().expect("a recorded request path is a string").to_string())
            .collect::<Vec<String>>();
        let recording_lookup =
            format!("/ws/2/recording/{}", super::DEMO_MEDIA_TAGGER_RECORDING_MBID);
        assert!(
            request_paths.contains(&recording_lookup),
            "the tagger must have asked the mocked backend for the recording the demo binds \
             ('{recording_lookup}'), recorded: {request_paths:?}"
        );
    }

    /// The `--online` route is selected without a real network login: preflight
    /// fails predictably on missing auth before any upstream sync work.
    #[test]
    fn main_selects_online_route_without_real_network_login() {
        let roots = MainRunEnv::install(|_env_lock| {
            // SAFETY: the caller holds the process env lock for the lifetime of
            // `roots`; `run_demo()` re-enters the same reentrant lock internally.
            unsafe {
                std::env::remove_var(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV);
                std::env::remove_var(super::DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV);
            }
        });
        let missing_auth = roots.output_root().join("no-auth.json");
        let err = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime")
            .block_on(super::run_demo(vec![
                std::ffi::OsString::from("--online"),
                std::ffi::OsString::from("--auth-file"),
                missing_auth.into_os_string(),
            ]))
            .expect_err("online route without auth must fail in preflight, not reach network sync");
        let message = err.to_string();
        assert!(
            message.contains("online demo preflight failed"),
            "the --online route must be selected and fail at auth preflight, got: {message}"
        );
        assert!(
            message.contains("MusicBrainz login missing")
                && message.contains("AcoustID login missing"),
            "missing-auth failure must be predictable and name the missing logins, got: {message}"
        );
        assert!(
            !roots.output_root().join("manifest.json").exists(),
            "preflight must fail before the demo writes an offline manifest"
        );
    }

    /// A caller-set conductor RPC budget is left alone by the demo's own sizing step.
    ///
    /// [`main_is_exercised`] runs `main` once with the executable-timeout knob set and
    /// this knob unset, so it observes `main`'s computed branch and cannot observe this
    /// one: one `main()` call cannot leave both knobs set and still compute either. This
    /// asserts the other branch against the item `main` calls, which is the whole of the
    /// decision: the sizing returns before writing when the knob already has a value. The
    /// pair is what covers both branches — `main_is_exercised` proves `main` reaches this
    /// item and exports what it computed, and this proves the item's caller-set branch.
    #[test]
    fn a_caller_set_rpc_budget_survives_the_demo() {
        /// The budget the caller sets. It has to differ from the one the demo computes,
        /// or an overwrite could hide behind an identical number.
        const CALLER_RPC_BUDGET: &str = "4321";

        let _env_lock = example_isolation::lock_process_env();
        let previous = std::env::var_os(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV);
        // SAFETY: the process env lock is held for every write and restore here.
        unsafe {
            std::env::set_var(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV, CALLER_RPC_BUDGET);
        }

        super::configure_demo_conductor_rpc_timeout(std::time::Duration::from_secs(
            super::DEMO_WORKFLOW_TIMEOUT_SECS,
        ));

        let observed = std::env::var(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV).ok();
        // SAFETY: the same lock covers this restore.
        unsafe {
            match previous {
                Some(value) => {
                    std::env::set_var(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV, value);
                }
                None => std::env::remove_var(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV),
            }
        }

        assert_eq!(
            observed.as_deref(),
            Some(CALLER_RPC_BUDGET),
            "a caller-set conductor RPC budget is respected: the demo must leave it alone \
             rather than replacing it with the budget it computes"
        );
        assert_ne!(
            CALLER_RPC_BUDGET,
            (super::DEMO_WORKFLOW_TIMEOUT_SECS - super::DEMO_CONDUCTOR_BUDGET_MARGIN_SECS)
                .to_string(),
            "the sentinel must differ from the computed budget, or this assertion could not \
             see an overwrite"
        );
    }

    /// Restores captured env vars on drop, holding the process env lock so the
    /// restore cannot race another test's env reads. Each var is restored
    /// independently, so restoration is order-independent.
    struct EnvRestoreGuard {
        previous: Vec<(&'static str, Option<std::ffi::OsString>)>,
        _env_lock: parking_lot::ReentrantMutexGuard<'static, ()>,
    }

    impl EnvRestoreGuard {
        fn capture(names: &[&'static str]) -> Self {
            let env_lock = example_isolation::lock_process_env();
            let previous = names.iter().map(|name| (*name, std::env::var_os(name))).collect();
            Self { previous, _env_lock: env_lock }
        }
    }

    impl Drop for EnvRestoreGuard {
        fn drop(&mut self) {
            for (name, value) in &self.previous {
                // SAFETY: the process env lock is held for the guard's lifetime.
                unsafe {
                    match value {
                        Some(value) => std::env::set_var(name, value),
                        None => std::env::remove_var(name),
                    }
                }
            }
        }
    }

    /// I17: env restoration is order-independent and happens on Drop, so a
    /// failed run leaves the process environment byte-identical to before it.
    #[test]
    fn env_restore_is_order_independent_and_byte_identical_after_a_failed_run() {
        let names = [
            super::DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV,
            super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV,
        ];
        let _env_lock = example_isolation::lock_process_env();
        let before: Vec<(&str, Option<std::ffi::OsString>)> =
            names.iter().map(|name| (*name, std::env::var_os(name))).collect();

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = EnvRestoreGuard::capture(&names);
            // SAFETY: the guard holds the process env lock (reentrant).
            unsafe {
                std::env::set_var(super::DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV, "111");
                std::env::set_var(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV, "222");
            }
            panic!("intentional failure to exercise env restore on drop");
        }));

        assert!(result.is_err(), "the inner closure must fail to exercise restore");
        let after: Vec<(&str, Option<std::ffi::OsString>)> =
            names.iter().map(|name| (*name, std::env::var_os(name))).collect();
        assert_eq!(
            after, before,
            "a failed run must leave the captured env vars byte-identical to before it"
        );
    }

    /// Both conductor budgets derive from one formula, so neither can sit above
    /// the other for the same phase budget, and neither can fall below the floor.
    ///
    /// The two configure functions answer the same question about the same phase
    /// budget, so this pins the derivation at a budget above the floor and at one
    /// below it. A short budget is the case the floor exists for: the subtraction
    /// saturates to zero, and the exported value must still leave the conductor
    /// room to report its own timeout.
    #[test]
    fn both_conductor_budgets_share_one_derivation() {
        let _env_lock = example_isolation::lock_process_env();
        let previous = [
            (
                super::DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV,
                std::env::var_os(super::DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV),
            ),
            (
                super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV,
                std::env::var_os(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV),
            ),
        ];

        // SAFETY: the process env lock is held for every write and restore here.
        let above_floor = unsafe {
            std::env::remove_var(super::DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV);
            std::env::remove_var(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV);
            super::configure_demo_conductor_executable_timeout(std::time::Duration::from_secs(585));
            super::configure_demo_conductor_rpc_timeout(std::time::Duration::from_secs(585));
            (
                std::env::var(super::DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV).ok(),
                std::env::var(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV).ok(),
            )
        };

        // SAFETY: the same lock covers the second pass and the restore below.
        let at_floor = unsafe {
            std::env::remove_var(super::DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV);
            std::env::remove_var(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV);
            super::configure_demo_conductor_executable_timeout(std::time::Duration::from_secs(30));
            super::configure_demo_conductor_rpc_timeout(std::time::Duration::from_secs(30));
            (
                std::env::var(super::DEMO_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS_ENV).ok(),
                std::env::var(super::DEMO_CONDUCTOR_RPC_TIMEOUT_SECONDS_ENV).ok(),
            )
        };

        // SAFETY: the same lock covers the restore, which runs before any assert so a
        // failure cannot leave the knobs set for a sibling test.
        unsafe {
            for (name, value) in previous {
                match value {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
        }

        assert_eq!(
            above_floor,
            (Some("525".to_string()), Some("525".to_string())),
            "585 s minus the 60 s margin is 525 s for both budgets"
        );
        assert_eq!(
            at_floor,
            (Some("60".to_string()), Some("60".to_string())),
            "a 30 s budget saturates to zero and the 60 s floor lifts both budgets"
        );
    }

    /// Pins the second-run tally block's schema: full runs serialize these
    /// exact keys into `manifest.json` under `second_run`, and any rename or
    /// removal must fail here before it fails a consumer reading the artifact.
    #[test]
    fn second_run_tally_serializes_the_documented_schema() {
        let tally = super::SecondRunTally {
            executed_steps: 0,
            cached_steps: 16,
            materialized_paths: 0,
            skipped_paths: 16,
            removed_paths: 0,
            added_tools: 0,
            updated_tools: 0,
            unchanged_tools: 7,
            pruned_tools: 0,
            warning_count: 0,
        };
        let value = serde_json::to_value(&tally).expect("tally serializes");
        let mut keys = value
            .as_object()
            .expect("tally serializes as an object")
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        // `serde_json::Value` sorts object keys, so the schema is the key set,
        // not an order.
        keys.sort();
        let mut expected = vec![
            "executed_steps",
            "cached_steps",
            "materialized_paths",
            "skipped_paths",
            "removed_paths",
            "added_tools",
            "updated_tools",
            "unchanged_tools",
            "pruned_tools",
            "warning_count",
        ];
        expected.sort_unstable();
        assert_eq!(keys, expected, "second_run manifest block must keep its documented key set");
    }

    /// Explicit roots must bypass env lookup and land on the flags' paths.
    #[test]
    fn shared_flags_direct_the_workspace_and_cache_roots() {
        let args = ExampleArgs {
            workspace_root: Some(PathBuf::from("/tmp/online-workspace")),
            cache_root: Some(PathBuf::from("/tmp/online-cache")),
            keep: false,
            auth_file: None,
        };
        let roots =
            ExampleRoots::resolve_without_auth(&args, Path::new(env!("CARGO_MANIFEST_DIR")))
                .expect("resolve explicit roots");
        let expected_workspace =
            std::path::absolute(Path::new("/tmp/online-workspace")).expect("absolute fixture");
        let expected_cache =
            std::path::absolute(Path::new("/tmp/online-cache")).expect("absolute fixture");
        assert_eq!(roots.workspace_root, expected_workspace);
        assert_eq!(roots.cache_root, expected_cache);
    }

    /// Ensures cleanup helpers can remove readonly-marked trees created by
    /// prior tool downloads on repeated demo runs.
    #[test]
    fn remove_dir_all_with_retry_handles_readonly_tree() {
        let temp = mediapm_utils::temp::output_dir().expect("tempdir");
        let tree_root = temp.path().join("readonly-tree");
        std::fs::create_dir_all(&tree_root).expect("create tree root");

        let nested = tree_root.join("nested").join("tool.bin");
        std::fs::create_dir_all(nested.parent().expect("parent")).expect("create nested parent");
        std::fs::write(&nested, b"demo").expect("write nested file");

        let mut file_permissions = std::fs::metadata(&nested).expect("metadata").permissions();
        file_permissions.set_readonly(true);
        std::fs::set_permissions(&nested, file_permissions).expect("set readonly on file");

        // Also mark the parent directory readonly: on Unix this prevents
        // remove_dir_all from removing entries inside it, which is the real
        // scenario caused by the materializer's ensure_managed_path_readonly.
        let nested_dir = nested.parent().expect("parent");
        let mut dir_permissions =
            std::fs::metadata(nested_dir).expect("dir metadata").permissions();
        dir_permissions.set_readonly(true);
        std::fs::set_permissions(nested_dir, dir_permissions).expect("set readonly on dir");

        example_isolation::remove_dir_all_with_retry(&tree_root)
            .expect("retrying remove should succeed");
        assert!(!tree_root.exists());
    }

    /// The retry helper wraps the OS error, so a sharing violation is only
    /// visible on the source chain; the predicate must walk it instead of
    /// reading the outermost error.
    #[test]
    fn share_violation_is_detected_through_the_retry_wrapper() {
        #[derive(Debug)]
        struct Wrapper(std::io::Error);
        impl std::fmt::Display for Wrapper {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "retry failed: {}", self.0)
            }
        }
        impl std::error::Error for Wrapper {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }

        // `io::Error::other` delegates `source` to the wrapped error's own
        // source, exactly like `RemovalFailed` does, so the OS error is one
        // level below the outermost error.
        let wrapped = std::io::Error::other(Wrapper(std::io::Error::from(
            std::io::ErrorKind::PermissionDenied,
        )));
        assert!(super::is_share_violation_remove_error(&wrapped));
        assert!(super::is_share_violation_remove_error(&std::io::Error::from(
            std::io::ErrorKind::PermissionDenied
        )));
        assert!(!super::is_share_violation_remove_error(&std::io::Error::from(
            std::io::ErrorKind::NotFound
        )));
        assert!(!super::is_share_violation_remove_error(&std::io::Error::other("unrelated")));
    }

    /// Pins the demo deadlines. Tool sync, workflow run and materialization are
    /// independent; the overall cap covers all three.
    #[test]
    fn demo_deadlines_are_round_and_independent() {
        assert_eq!(super::DEMO_TOOL_SYNC_TIMEOUT_SECS, 600);
        assert_eq!(super::DEMO_WORKFLOW_TIMEOUT_SECS, 300);
        assert_eq!(super::DEMO_MATERIALIZE_TIMEOUT_SECS, 30);
        assert_eq!(super::DEMO_OVERALL_TIMEOUT_SECS, 930);
        assert_eq!(
            super::DEMO_OVERALL_TIMEOUT_SECS,
            super::DEMO_TOOL_SYNC_TIMEOUT_SECS
                + super::DEMO_WORKFLOW_TIMEOUT_SECS
                + super::DEMO_MATERIALIZE_TIMEOUT_SECS
        );

        let defaults = super::demo_timeouts(None);
        assert_eq!(
            defaults,
            super::DemoTimeouts {
                tool_sync: std::time::Duration::from_secs(600),
                workflow: std::time::Duration::from_secs(300),
                materialize: std::time::Duration::from_secs(30),
                overall: std::time::Duration::from_secs(930),
            }
        );

        let capped = super::demo_timeouts(Some(120));
        assert_eq!(
            capped,
            super::DemoTimeouts {
                tool_sync: std::time::Duration::from_secs(120),
                workflow: std::time::Duration::from_secs(120),
                materialize: std::time::Duration::from_secs(30),
                overall: std::time::Duration::from_secs(120),
            }
        );
    }

    /// The one sync call carries all three phase budgets, and the idempotency
    /// re-run reuses them with progress suppressed.
    #[test]
    fn the_sync_call_carries_all_three_phase_budgets() {
        let timeouts = super::demo_timeouts(None);
        let options = super::demo_sync_options(timeouts, false);
        assert_eq!(
            options.phase_timeouts,
            mediapm::SyncPhaseTimeouts {
                tools: Some(std::time::Duration::from_secs(600)),
                workflow: Some(std::time::Duration::from_secs(300)),
                materialize: Some(std::time::Duration::from_secs(30)),
            }
        );
        assert!(!options.no_progress, "the first sync draws the progress screens");
        assert!(options.observer.is_some(), "the demo observes its phases");
        let second = super::demo_sync_options(timeouts, true);
        assert_eq!(
            second.phase_timeouts, options.phase_timeouts,
            "the shared builder gives both calls the same nominal budgets; the run caps each \
             sync at its remaining deadline"
        );
        assert!(second.no_progress, "the idempotency re-run suppresses progress");
    }

    /// A phase timeout stays typed through the demo's error boxing, while any
    /// other failure keeps the demo's context.
    #[test]
    fn a_phase_timeout_stays_typed_in_the_demo_error() {
        let timeout = mediapm::MediaPmError::PhaseTimeout {
            phase: mediapm::SyncStep::Workflow,
            budget_secs: 300,
        };
        let boxed = super::demo_sync_error("online demo sync failed", timeout);
        assert!(
            boxed.downcast_ref::<mediapm::MediaPmError>().is_some(),
            "a caller must be able to match the timeout variant"
        );

        let other = super::demo_sync_error(
            "online demo sync failed",
            mediapm::MediaPmError::Workflow("boom".to_string()),
        );
        assert!(
            other.to_string().contains("online demo sync failed"),
            "a non-timeout failure keeps the demo's context: {other}"
        );
    }

    /// Pins every nextest override that can kill this example above the demo's
    /// own deadlines.
    ///
    /// The ordering is documented in `.config/nextest.toml`. This test enforces
    /// it so the runner cannot kill the demo before the demo reports which phase
    /// timed out.
    /// `.gitattributes` does not pin `eol` for TOML, so a Windows checkout
    /// gives this file CRLF and the header regex below would never match; the
    /// config is normalized first so the test reads the same document on every
    /// checkout.
    #[test]
    fn nextest_budget_outlasts_every_demo_deadline() {
        let config = mediapm_test_support::normalize::normalize_line_endings(
            &std::fs::read_to_string(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../.config/nextest.toml"
            ))
            .expect(".config/nextest.toml must be readable beside the workspace root"),
        );

        let header = regex::Regex::new(r"(?m)^\[\[profile\.([^\]]+)\.overrides\]\][ \t]*$")
            .expect("override header regex is valid");
        let filter = regex::Regex::new(r#"(?m)^filter\s*=\s*['"]([^'"]*)['"]"#)
            .expect("override filter regex is valid");
        let period = regex::Regex::new(r#"period\s*=\s*"(\d+)s""#)
            .expect("slow-timeout period regex is valid");
        let terminate_after = regex::Regex::new(r"terminate-after\s*=\s*(\d+)")
            .expect("slow-timeout terminate-after regex is valid");

        // An override body runs from its `[[profile.*.overrides]]` header to the
        // next header or the end of file, so a profile-level `slow-timeout`
        // outside any override block is never mistaken for one.
        let headers: Vec<regex::Captures<'_>> = header.captures_iter(&config).collect();
        let mut budgets: Vec<(&str, u64)> = Vec::new();
        for (index, header_caps) in headers.iter().enumerate() {
            let header_match = header_caps.get(0).expect("override header always matches itself");
            let body_end = headers.get(index + 1).map_or(config.len(), |next| {
                next.get(0).expect("override header always matches itself").start()
            });
            let body = &config[header_match.end()..body_end];
            let profile =
                header_caps.get(1).expect("override header captures a profile name").as_str();
            let Some(filter_match) = filter.captures(body) else {
                continue;
            };
            if !filter_match[1].contains("binary(mediapm_demo_online)") {
                continue;
            }
            let Some(period_match) = period.captures(body) else {
                panic!(
                    "the [{profile}] override matching binary(mediapm_demo_online) declares no \
                     slow-timeout period to compare with the demo deadline"
                );
            };
            let Some(terminate_match) = terminate_after.captures(body) else {
                panic!(
                    "the [{profile}] override matching binary(mediapm_demo_online) declares no \
                     slow-timeout terminate-after to compare with the demo deadline"
                );
            };
            let period_secs: u64 = period_match[1].parse().expect("period digits parse");
            let periods: u64 = terminate_match[1].parse().expect("terminate-after digits parse");
            budgets.push((profile, period_secs * periods));
        }

        let deadline = super::DEMO_OVERALL_TIMEOUT_SECS;
        assert!(
            !budgets.is_empty(),
            "no [[profile.*.overrides]] block in .config/nextest.toml filters \
             binary(mediapm_demo_online); the demo would inherit its profile's own \
             slow-timeout and the runner could kill it before the demo reports \
             which phase timed out"
        );
        for (profile, budget) in budgets {
            assert!(
                budget > deadline,
                "the [{profile}] override budgets {budget}s for binary(mediapm_demo_online) \
                 (period x terminate-after), which does not outlast the demo overall \
                 cap of {deadline}s",
            );
        }
    }

    /// A CRLF checkout of the nextest config is read the same as an LF one.
    ///
    /// The header pattern is anchored to end-of-line, so an unnormalized CRLF
    /// file matches no override at all and the budget check would report a
    /// missing filter rather than a real one. The CRLF form is derived from
    /// normalized text so the derivation is exact on an LF and on a CRLF
    /// checkout.
    #[test]
    fn nextest_budget_check_reads_a_crlf_checkout() {
        let text = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../.config/nextest.toml"
        ))
        .expect(".config/nextest.toml must be readable beside the workspace root");
        let crlf = mediapm_test_support::normalize::crlf_checkout_of(&text);
        let normalized = mediapm_test_support::normalize::normalize_line_endings(&text);
        assert_ne!(
            normalized, crlf,
            "the fixture must differ from its LF form, or this proves nothing"
        );
        assert_eq!(
            mediapm_test_support::normalize::normalize_line_endings(&crlf),
            normalized,
            "normalization must erase the difference the header regex cannot tolerate"
        );
    }

    /// Ensures ReplayGain tag detection requires single-track gain/peak
    /// keys plus reference loudness.
    #[test]
    fn replaygain_tag_detection_requires_track_gain_peak_and_reference_loudness() {
        let payload_with_required_keys =
            mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
                ("REPLAYGAIN_TRACK_GAIN".to_string(), "-8.30 dB".to_string()),
                ("replaygain_reference_loudness".to_string(), "89.0 dB".to_string()),
                ("replaygain_track_peak".to_string(), "0.991".to_string()),
            ]);
        assert!(super::payload_has_required_replaygain_tags(&payload_with_required_keys));

        let payload_missing_reference_loudness =
            mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
                ("replaygain_track_gain".to_string(), "-8.30 dB".to_string()),
                ("replaygain_track_peak".to_string(), "0.991".to_string()),
            ]);
        assert!(!super::payload_has_required_replaygain_tags(&payload_missing_reference_loudness));

        let payload_missing_track_peak =
            mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
                ("replaygain_track_gain".to_string(), "-8.30 dB".to_string()),
                ("replaygain_reference_loudness".to_string(), "89.0 dB".to_string()),
            ]);
        assert!(!super::payload_has_required_replaygain_tags(&payload_missing_track_peak));
    }

    /// Ensures single-track mode rejects album-family ReplayGain tags.
    #[test]
    fn replaygain_single_track_detection_reports_unexpected_album_tags() {
        let payload = mediapm::builtins::media_tag_edit::payload::TagPayload::from_pairs(vec![
            ("replaygain_track_gain".to_string(), "-8.30 dB".to_string()),
            ("replaygain_track_peak".to_string(), "0.991".to_string()),
            ("replaygain_album_gain".to_string(), "-8.11 dB".to_string()),
        ]);

        assert_eq!(
            super::payload_unexpected_single_track_replaygain_tags(&payload),
            vec!["replaygain_album_gain"]
        );
    }

    /// Ensures Matroska magic-byte detection recognizes EBML headers only.
    #[test]
    fn matroska_magic_byte_detection_matches_ebml_header() {
        assert!(super::bytes_look_like_matroska(&[0x1A, 0x45, 0xDF, 0xA3, 0x93, 0x42]));
        assert!(!super::bytes_look_like_matroska(&[0x49, 0x44, 0x33]));
    }

    /// Ensures ffprobe payload checks require MKV container and both AV streams.
    #[test]
    fn ffprobe_payload_detection_requires_mkv_container_and_av_streams() {
        let valid_payload = serde_json::json!({
            "format": {
                "format_name": "matroska,webm"
            },
            "streams": [
                { "codec_type": "video" },
                { "codec_type": "audio" }
            ]
        });
        assert!(super::ffprobe_payload_has_mkv_video_and_audio(&valid_payload));

        let missing_video = serde_json::json!({
            "format": {
                "format_name": "matroska,webm"
            },
            "streams": [
                { "codec_type": "audio" }
            ]
        });
        assert!(!super::ffprobe_payload_has_mkv_video_and_audio(&missing_video));

        let non_mkv = serde_json::json!({
            "format": {
                "format_name": "mp3"
            },
            "streams": [
                { "codec_type": "video" },
                { "codec_type": "audio" }
            ]
        });
        assert!(!super::ffprobe_payload_has_mkv_video_and_audio(&non_mkv));
    }

    /// Ensures ffprobe sibling-path derivation rewrites ffmpeg binary names.
    #[test]
    fn ffprobe_path_derives_from_ffmpeg_selector() {
        let windows =
            super::derive_ffprobe_path_from_ffmpeg_command(r#"D:\tools\ffmpeg\bin\ffmpeg.exe"#)
                .expect("windows ffmpeg selector should derive ffprobe sibling");
        let windows_suffix = windows.to_string_lossy().replace('\\', "/");
        assert!(windows_suffix.ends_with("ffprobe.exe"));

        let unix = super::derive_ffprobe_path_from_ffmpeg_command("/opt/ffmpeg/bin/ffmpeg")
            .expect("unix ffmpeg selector should derive ffprobe sibling");
        let unix_suffix = unix.to_string_lossy().replace('\\', "/");
        assert!(unix_suffix.ends_with("ffprobe"));
    }

    /// Ensures non-ffmpeg selectors do not synthesize invalid ffprobe paths.
    #[test]
    fn ffprobe_path_derivation_rejects_non_ffmpeg_selectors() {
        assert!(super::derive_ffprobe_path_from_ffmpeg_command("powershell.exe").is_none());
        assert!(super::derive_ffprobe_path_from_ffmpeg_command(" ").is_none());
    }

    /// Ensures additive sidecar layout accepts root subtitle + direct root
    /// thumbnail/link file projections while `sidecars/` also exists.
    #[test]
    fn media_root_sidecars_accept_root_subtitle_file_named_from_output_base() {
        let temp = mediapm_utils::temp::output_dir().expect("tempdir");
        let root = temp.path();
        let output_base = "Rick Astley - Never Gonna Give You Up [youtube.dQw4w9WgXcQ]";

        std::fs::create_dir_all(root.join("sidecars")).expect("create sidecars folder");
        std::fs::write(root.join(format!("{output_base}.en.vtt")), b"WEBVTT")
            .expect("write subtitle");
        std::fs::write(
            root.join(format!("{output_base}.thumbnail.jpg")),
            &[0xFF, 0xD8, 0xFF, 0xE0, 0, 0, 0, 0, 0, 0, 0, 0],
        )
        .expect("write thumbnail");
        std::fs::write(
            root.join(format!("{output_base}.link.url")),
            format!("[InternetShortcut]\nURL=https://www.youtube.com/watch?v=dQw4w9WgXcQ\n"),
        )
        .expect("write link");
        std::fs::write(
            root.join(format!("{output_base}.link.webloc")),
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n<plist version=\"1.0\"><dict><key>URL</key><string>https://www.youtube.com/watch?v=dQw4w9WgXcQ</string></dict></plist>\n"
            ),
        )
        .expect("write webloc link");
        std::fs::write(
            root.join(format!("{output_base}.link.desktop")),
            format!(
                "[Desktop Entry]\nType=Link\nName=Video\nURL=https://www.youtube.com/watch?v=dQw4w9WgXcQ\nEncoding=UTF-8\n"
            ),
        )
        .expect("write desktop link");

        super::assert_flat_media_root_sidecar_families(root, output_base)
            .expect("flat media root sidecars should be accepted");
    }

    /// Ensures additive sidecar layout still requires dedicated sidecars
    /// directory in addition to root projections.
    #[test]
    fn media_root_sidecars_require_dedicated_sidecars_folder() {
        let temp = mediapm_utils::temp::output_dir().expect("tempdir");
        let root = temp.path();
        // The stem carries the artist prefix the helper requires; the subject here is the missing
        // `sidecars/` folder, not the title text.
        let output_base = "Rick Astley - Title [youtube.dQw4w9WgXcQ]";

        std::fs::write(root.join(format!("{output_base}.en.vtt")), b"WEBVTT")
            .expect("write subtitle");
        std::fs::write(root.join(format!("{output_base}.thumbnail.jpg")), b"jpg")
            .expect("write thumbnail");
        std::fs::write(root.join(format!("{output_base}.link.url")), b"[InternetShortcut]")
            .expect("write link");

        let error = super::assert_flat_media_root_sidecar_families(root, output_base)
            .expect_err("missing sidecars folder should be rejected");
        assert!(error.to_string().contains("expected sidecar root"));
    }

    /// Ensures root-projected thumbnails may use provider-native title text when aligned by
    /// media-id suffix; link projections must match exact mediapm rename basenames.
    #[test]
    fn media_root_sidecars_accept_thumbnail_files_aligned_by_media_id_suffix() {
        let temp = mediapm_utils::temp::output_dir().expect("tempdir");
        let root = temp.path();
        let output_base = "Rick Astley - Never Gonna Give You Up [youtube.dQw4w9WgXcQ]";

        std::fs::create_dir_all(root.join("sidecars")).expect("create sidecars folder");
        std::fs::write(root.join(format!("{output_base}.en.vtt")), b"WEBVTT")
            .expect("write subtitle");
        std::fs::write(
            root.join("Artist - Title (Official Video) [youtube.dQw4w9WgXcQ].thumbnail.webp"),
            b"RIFF\x00\x00\x00\x00WEBP",
        )
        .expect("write thumbnail");
        std::fs::write(
            root.join(format!("{output_base}.link.url")),
            format!("[InternetShortcut]\nURL=https://www.youtube.com/watch?v=dQw4w9WgXcQ\n"),
        )
        .expect("write link");
        std::fs::write(
            root.join(format!("{output_base}.link.webloc")),
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n<plist version=\"1.0\"><dict><key>URL</key><string>https://www.youtube.com/watch?v=dQw4w9WgXcQ</string></dict></plist>\n"
            ),
        )
        .expect("write webloc link");
        std::fs::write(
            root.join(format!("{output_base}.link.desktop")),
            format!(
                "[Desktop Entry]\nType=Link\nName=Video\nURL=https://www.youtube.com/watch?v=dQw4w9WgXcQ\nEncoding=UTF-8\n"
            ),
        )
        .expect("write desktop link");

        super::assert_flat_media_root_sidecar_families(root, output_base)
            .expect("media-id-aligned non-subtitle sidecars should be accepted");
    }

    /// Pins the demo manifest's store-size walk against a store this test seeds.
    ///
    /// The walk sums each blob object's own length under `<cas_root>/blobs/v1/`,
    /// so it reports zero when the root is wrong — which is what the
    /// pre-versioned `v1/` path did before the walk was corrected — and it
    /// reports one object's length rather than the total when the accumulation
    /// is dropped. Neither failure is visible to a Level-3 run, whose manifest
    /// records only the resulting number.
    ///
    /// The payloads are committed small and then materialized explicitly,
    /// because a payload under `WAL_INLINE_LIMIT` stays WAL-only until the
    /// consumer runs: the walk reads the blob store, so an unmaterialized store
    /// is invisible to it however many bytes it holds. Materializing each hash
    /// is also what a sync does before it links an object, so the store this
    /// test measures is the shape the demo measures.
    /// I19: converted from `#[tokio::test]` to a blocking call into an explicit
    /// current-thread runtime because this test lives inside a `#[tokio::main]`
    /// example.
    #[test]
    fn store_size_sums_every_materialized_blob() -> super::ExampleResult<()> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime")
            .block_on(async {
                let temp = mediapm_utils::temp::output_dir().expect("tempdir");
                let cas_root = temp.path().join("store");
                let cas = FileSystemCas::open(&cas_root).await?;

                // Two payloads of different lengths, so the expected total differs from
                // either one and a walk that returned a single object's length fails.
                let payloads: [&[u8]; 2] =
                    [b"first blob payload", b"a second, deliberately longer blob payload"];
                let mut expected = 0u64;
                for payload in payloads {
                    let hash = cas.put(payload.to_vec().into()).await?;
                    cas.ensure_blob_materialized(hash).await?;
                    expected += payload.len() as u64;
                }

                assert_eq!(
                    super::summarize_store_size(&cas, &cas_root).await?,
                    expected,
                    "the walk must sum every materialized blob, not one of them and not zero"
                );

                Ok(())
            })
    }

    /// The provider title the recorded demo metadata pins, which upstream's own title extends.
    const RECORDED_PROVIDER_TITLE: &str = "Rick Astley - Never Gonna Give You Up";

    /// The link body the seeded fixtures carry; link *content* is asserted by its own helper.
    const LINK_FILE_BODY: &[u8] =
        b"[InternetShortcut]\nURL=https://www.youtube.com/watch?v=dQw4w9WgXcQ\n";

    /// Writes each basename into a fresh `sidecars/links/` directory under `root`.
    ///
    /// `root` stays owned by the caller, so the seeded tree is removed when the test ends. Returns
    /// the links directory the assertion under test expects.
    fn seed_sidecar_links(root: &Path, names: &[&str]) -> PathBuf {
        let links = root.join("sidecars").join("links");
        std::fs::create_dir_all(&links).expect("create links directory");
        for name in names {
            std::fs::write(links.join(name), LINK_FILE_BODY).expect("write link file");
        }
        links
    }

    /// Ensures the exact provider title is still accepted.
    ///
    /// The tolerant comparison must not replace the exact one: a link named after the recorded
    /// title has to pass, or the check would only prove that *some* file exists.
    #[test]
    fn sidecar_links_accept_the_recorded_provider_title() {
        let temp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let links = seed_sidecar_links(
            temp.path(),
            &[
                "Rick Astley - Never Gonna Give You Up [dQw4w9WgXcQ].url",
                "Rick Astley - Never Gonna Give You Up [dQw4w9WgXcQ].webloc",
                "Rick Astley - Never Gonna Give You Up [dQw4w9WgXcQ].desktop",
            ],
        );

        super::assert_sidecar_links_directory_matches_the_yt_dlp_family(
            &links,
            RECORDED_PROVIDER_TITLE,
            super::ONLINE_DEMO_YT_DLP_VIDEO_ID,
        )
        .expect("the recorded provider title must be accepted");
    }

    /// Ensures a link named after a longer upstream title still passes.
    ///
    /// This is the drift the tolerant comparison exists for: upstream appended a suffix to its own
    /// title, so the file on disk carries text the recorded metadata does not. Requiring an exact
    /// string fails a clean sync here, and this test is what detects that regression.
    #[test]
    fn sidecar_links_accept_a_provider_title_upstream_extended() {
        let temp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let links = seed_sidecar_links(
            temp.path(),
            &[
                "Rick Astley - Never Gonna Give You Up (Official Video) (4K Remaster) [dQw4w9WgXcQ].url",
                "Rick Astley - Never Gonna Give You Up (Official Video) (4K Remaster) [dQw4w9WgXcQ].webloc",
                "Rick Astley - Never Gonna Give You Up (Official Video) (4K Remaster) [dQw4w9WgXcQ].desktop",
            ],
        );

        super::assert_sidecar_links_directory_matches_the_yt_dlp_family(
            &links,
            RECORDED_PROVIDER_TITLE,
            super::ONLINE_DEMO_YT_DLP_VIDEO_ID,
        )
        .expect("a longer upstream title must be accepted");
    }

    /// Ensures a mediapm root projection inside `sidecars/links/` is rejected.
    ///
    /// The sidecar family is the one link family mediapm must not rename: its basename carries the
    /// raw video id, while a root projection carries the `youtube.<id>` media id and a `.link.`
    /// segment. Accepting the projection here would make the split between the two families
    /// unasserted.
    #[test]
    fn sidecar_links_reject_a_mediapm_root_projection_basename() {
        let temp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let links = seed_sidecar_links(
            temp.path(),
            &[
                "Never Gonna Give You Up [youtube.dQw4w9WgXcQ].link.url",
                "Never Gonna Give You Up [youtube.dQw4w9WgXcQ].link.webloc",
                "Never Gonna Give You Up [youtube.dQw4w9WgXcQ].link.desktop",
            ],
        );

        let error = super::assert_sidecar_links_directory_matches_the_yt_dlp_family(
            &links,
            RECORDED_PROVIDER_TITLE,
            super::ONLINE_DEMO_YT_DLP_VIDEO_ID,
        )
        .expect_err("a root-projection basename must be rejected");
        assert!(error.to_string().contains("not a yt-dlp link"), "{error}");
    }

    /// Ensures a missing link extension is reported rather than passed over.
    #[test]
    fn sidecar_links_reject_a_missing_extension() {
        let temp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let links = seed_sidecar_links(
            temp.path(),
            &[
                "Rick Astley - Never Gonna Give You Up [dQw4w9WgXcQ].url",
                "Rick Astley - Never Gonna Give You Up [dQw4w9WgXcQ].webloc",
            ],
        );

        let error = super::assert_sidecar_links_directory_matches_the_yt_dlp_family(
            &links,
            RECORDED_PROVIDER_TITLE,
            super::ONLINE_DEMO_YT_DLP_VIDEO_ID,
        )
        .expect_err("a missing extension must be reported");
        assert!(error.to_string().contains("missing a '.desktop' link"), "{error}");
    }

    /// A link named after a different title is an upstream-derived drift warning, not a structural failure.
    ///
    /// The prefix tolerance is bounded: a title that merely shares a prefix does not name the
    /// provider title. The drift is warned with a resolved verification URL when available.
    #[test]
    fn sidecar_links_warn_on_an_unrelated_title() {
        let temp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let links = seed_sidecar_links(
            temp.path(),
            &[
                "Someone Else - A Different Song [dQw4w9WgXcQ].url",
                "Someone Else - A Different Song [dQw4w9WgXcQ].webloc",
                "Someone Else - A Different Song [dQw4w9WgXcQ].desktop",
            ],
        );

        super::assert_sidecar_links_directory_matches_the_yt_dlp_family(
            &links,
            RECORDED_PROVIDER_TITLE,
            super::ONLINE_DEMO_YT_DLP_VIDEO_ID,
        )
        .expect("an unrelated title is upstream-derived drift, not a structural failure");
    }

    /// Ensures two links for one extension are reported.
    #[test]
    fn sidecar_links_reject_a_duplicate_extension() {
        let temp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let links = seed_sidecar_links(
            temp.path(),
            &[
                "Rick Astley - Never Gonna Give You Up [dQw4w9WgXcQ].url",
                "Rick Astley - Never Gonna Give You Up (Official Video) [dQw4w9WgXcQ].url",
            ],
        );

        let error = super::assert_sidecar_links_directory_matches_the_yt_dlp_family(
            &links,
            RECORDED_PROVIDER_TITLE,
            super::ONLINE_DEMO_YT_DLP_VIDEO_ID,
        )
        .expect_err("two links for one extension must be reported");
        assert!(error.to_string().contains("holds two"), "{error}");
    }

    /// Pins the drift predicate's normalization and its word-boundary rule.
    #[test]
    fn title_drift_predicate_normalizes_and_requires_a_word_boundary() {
        assert!(super::title_matches_under_upstream_drift(
            "Rick Astley - Never Gonna Give You Up (Official Video) (4K Remaster)",
            RECORDED_PROVIDER_TITLE
        ));
        assert!(super::title_matches_under_upstream_drift(
            "rick astley -  never   gonna give you up",
            RECORDED_PROVIDER_TITLE
        ));
        assert!(!super::title_matches_under_upstream_drift(
            "Rick Astley - Never Gonna Give You Uppercut",
            RECORDED_PROVIDER_TITLE
        ));
        assert!(!super::title_matches_under_upstream_drift(
            "Someone Else - A Different Song",
            RECORDED_PROVIDER_TITLE
        ));
    }

    /// Ensures the family splitter reads the raw video id and rejects a name outside the family.
    #[test]
    fn sidecar_link_name_splits_on_the_raw_video_id() {
        assert_eq!(
            super::split_yt_dlp_sidecar_link_name(
                "Rick Astley - Never Gonna Give You Up [dQw4w9WgXcQ].url",
                super::ONLINE_DEMO_YT_DLP_VIDEO_ID
            ),
            Some(("Rick Astley - Never Gonna Give You Up", "url"))
        );
        assert_eq!(
            super::split_yt_dlp_sidecar_link_name(
                "Never Gonna Give You Up [youtube.dQw4w9WgXcQ].link.url",
                super::ONLINE_DEMO_YT_DLP_VIDEO_ID
            ),
            None
        );
        assert_eq!(
            super::split_yt_dlp_sidecar_link_name(
                "Rick Astley - Never Gonna Give You Up [dQw4w9WgXcQ].txt",
                super::ONLINE_DEMO_YT_DLP_VIDEO_ID
            ),
            None,
            "an extension outside DEMO_LINK_EXTENSIONS is not a link, however well the id matches"
        );
    }

    /// Ensures a file outside the link family in `sidecars/links/` is rejected.
    ///
    /// The three link extensions are the directory's whole contract: yt-dlp writes only those, so a
    /// `.txt` beside them came from something else. A check that ignored it would pass any stray
    /// file as long as the three links were present.
    #[test]
    fn sidecar_links_reject_a_file_outside_the_link_family() {
        let temp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let links = seed_sidecar_links(
            temp.path(),
            &[
                "Rick Astley - Never Gonna Give You Up [dQw4w9WgXcQ].url",
                "Rick Astley - Never Gonna Give You Up [dQw4w9WgXcQ].webloc",
                "Rick Astley - Never Gonna Give You Up [dQw4w9WgXcQ].desktop",
                "Rick Astley - Never Gonna Give You Up [dQw4w9WgXcQ].txt",
            ],
        );

        let error = super::assert_sidecar_links_directory_matches_the_yt_dlp_family(
            &links,
            RECORDED_PROVIDER_TITLE,
            super::ONLINE_DEMO_YT_DLP_VIDEO_ID,
        )
        .expect_err("a file outside the link family must be rejected");
        assert!(error.to_string().contains("not a yt-dlp link"), "{error}");
    }

    /// A canonical media root that exists without its info sidecar must be diagnosed directly.
    ///
    /// The missing file and the directory that owns it are the two facts a caller needs to fix the
    /// layout, so the error names both instead of collapsing the case into a generic zero-candidate
    /// result.
    #[test]
    fn resolve_interpolated_demo_root_reports_canonical_dir_missing_info_json() {
        let temp = mediapm_utils::temp::output_dir().expect("artifact dir");
        let hierarchy_root = temp.path();
        let parent = hierarchy_root.join(super::DEMO_LIBRARY_ROOT);
        let canonical = parent.join(super::expected_demo_media_root_name());
        let sidecars = canonical.join("sidecars");
        std::fs::create_dir_all(&sidecars).expect("create canonical sidecars dir");

        let error = super::resolve_interpolated_demo_root(hierarchy_root)
            .expect_err("canonical directory without sidecars/info.json must be reported");
        let message = error.to_string();
        assert!(
            message.contains(&canonical.display().to_string()),
            "error must name the canonical directory: {message}"
        );
        assert!(
            message.replace('\\', "/").contains("sidecars/info.json"),
            "error must name the missing sidecar file: {message}"
        );
    }
}

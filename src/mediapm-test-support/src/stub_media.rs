//! Stub tool payloads and a minimal offline fixture for hermetic runs.
//!
//! [`stub_payload_bytes_for`] builds deterministic stub payload bytes for a
//! managed tool slot so tests can provision through the generic fallback chain
//! without network downloads.
//!
//! [`mount_stub_fixture`] writes the smallest offline fixture a demo run needs:
//! the manifest the `yt-dlp` stub emits, an invocation record, and one
//! `ffprobe` executable copy for the materializer's hard-coded bare-`ffprobe`
//! probe. Other managed tools are provisioned through generated payload bytes.
//!
//! The manifest path and invocation record are published through
//! [`MANIFEST_ENV`] and [`INVOCATION_RECORD_ENV`]; the stub binary reads them
//! from its environment.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use crate::stub_payload::{PayloadFormat, StubEntry};
use crate::stub_tool::stub_tool_path;

/// Environment variable naming the manifest a `yt-dlp`-named stub emits.
///
/// The command line belongs to the real tool, so the manifest path cannot
/// travel on it. The stub binary reads this name from its environment.
pub const MANIFEST_ENV: &str = "MEDIAPM_STUB_MANIFEST";

/// Environment variable naming the file every stub invocation is recorded in.
pub const INVOCATION_RECORD_ENV: &str = "MEDIAPM_STUB_INVOCATIONS";

/// The upstream title the offline yt-dlp artifacts are named after.
///
/// The sandbox output template is `%(title)s [%(id)s]%(playlist_index|)s__mediapm__`, so this
/// text is both part of every emitted file name and the `title` the emitted
/// `info.json` reports — the demo reads that field as the provider title
/// (`load_resolved_demo_metadata` in
/// `src/mediapm/examples/mediapm_demo_online.rs`) and compares the link sidecars
/// against it. It is the artist-prefixed form because that is what upstream's
/// own title carries.
pub const PROVIDER_TITLE: &str = "Rick Astley - Never Gonna Give You Up";

/// The raw video id the offline yt-dlp artifact names carry.
///
/// The demo pins the same id (`ONLINE_DEMO_YT_DLP_VIDEO_ID` in
/// `src/mediapm/src/demo_hierarchy_spec.rs`) and asserts it in the emitted
/// `info.json`, in the sidecar link names, and in the emitted URL files.
pub const VIDEO_ID: &str = "dQw4w9WgXcQ";

/// The page the offline yt-dlp artifacts point at.
///
/// The demo asserts this URL in the emitted `.url`, `.webloc` and `.desktop`
/// files (`ONLINE_DEMO_YOUTUBE_URL` in `src/mediapm/src/demo_hierarchy_spec.rs`).
pub const SOURCE_URL: &str = "https://www.youtube.com/watch?v=dQw4w9WgXcQ";

/// The sandbox directory the yt-dlp preset's `--paths` option writes under.
const SANDBOX_DOWNLOADS_DIR: &str = "downloads";

/// The offline fixture directory holding the sidecar source files the manifest reads.
const SIDECAR_SOURCE_DIR: &str = "emit";

/// One recorded invocation of a stub executable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StubInvocation {
    /// The program's file stem, which is what selected the stub's mode.
    pub tool: String,
    /// The arguments the invocation carried, in order.
    pub args: Vec<String>,
}

/// Minimal offline fixture for an example run: a yt-dlp emit manifest, an invocation log, and a
/// single `ffprobe` executable copy for the materializer's hard-coded bare-`ffprobe` probe.
pub struct StubFixture {
    /// The directory holding the manifest, record, and ffprobe copy.
    dir: PathBuf,
    /// The manifest the `yt-dlp` stub emits.
    manifest: PathBuf,
    /// The file every invocation appends to.
    invocations: PathBuf,
}

impl StubFixture {
    /// The fixture directory.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The manifest the `yt-dlp` stub emits.
    #[must_use]
    pub fn manifest_path(&self) -> &Path {
        &self.manifest
    }

    /// The file every invocation appends to.
    #[must_use]
    pub fn invocations_path(&self) -> &Path {
        &self.invocations
    }

    /// The host-environment names stub binaries read for manifest emission and invocation logging.
    #[must_use]
    pub const fn inherited_env_names() -> &'static [&'static str] {
        &[MANIFEST_ENV, INVOCATION_RECORD_ENV]
    }

    /// The environment pairs a run publishes so stub binaries can emit the manifest and record invocations.
    #[must_use]
    pub fn env_pairs(&self) -> Vec<(&'static str, String)> {
        vec![
            (MANIFEST_ENV, self.manifest.display().to_string()),
            (INVOCATION_RECORD_ENV, self.invocations.display().to_string()),
        ]
    }

    /// Every invocation recorded so far, in the order the stubs ran.
    #[must_use]
    pub fn invocations(&self) -> Vec<StubInvocation> {
        let Ok(text) = std::fs::read_to_string(&self.invocations) else {
            return Vec::new();
        };
        text.lines()
            .map(|line| {
                let mut fields = line.split('\0');
                let tool = fields.next().unwrap_or_default().to_string();
                let args = fields.map(str::to_string).collect();
                StubInvocation { tool, args }
            })
            .collect()
    }
}

/// Writes the offline fixture's manifest, invocation record, and a single `ffprobe` executable copy into `dir`.
///
/// `fixture` is the media file the emitted artifact carries: the manifest names
/// it as the source of the media file, so the stub writes the committed fixture's
/// bytes without a copy of them in the chain.
///
/// # Panics
///
/// Panics when the stub cannot be located or copied, when a sidecar source or
/// the manifest cannot be written, or when `fixture` is not a readable file.
#[must_use]
pub fn mount_stub_fixture(dir: &Path, fixture: &Path) -> StubFixture {
    let stub = stub_tool_path();
    let ffprobe = dir.join(format!("ffprobe{}", std::env::consts::EXE_SUFFIX));
    std::fs::copy(&stub, &ffprobe).unwrap_or_else(|error| {
        panic!("cannot copy the stub to '{}': {error}", ffprobe.display());
    });

    let manifest = dir.join("yt-dlp.manifest");
    let contents = yt_dlp_manifest(dir, fixture);
    std::fs::write(&manifest, contents)
        .unwrap_or_else(|error| panic!("cannot write '{}': {error}", manifest.display()));

    let invocations = dir.join("invocations.log");
    std::fs::write(&invocations, b"")
        .unwrap_or_else(|error| panic!("cannot write '{}': {error}", invocations.display()));

    StubFixture { dir: dir.to_path_buf(), manifest, invocations }
}

/// Writes the sidecar sources into `dir` and returns the manifest's contents.
///
/// # Panics
///
/// Panics when a source or the fixture cannot be read, or when a source cannot
/// be written.
fn yt_dlp_manifest(dir: &Path, fixture: &Path) -> String {
    let sources = dir.join(SIDECAR_SOURCE_DIR);
    std::fs::create_dir_all(&sources)
        .unwrap_or_else(|error| panic!("cannot create '{}': {error}", sources.display()));

    let stem = format!("{PROVIDER_TITLE} [{VIDEO_ID}]__mediapm__");
    // The media file is the fixture itself, so the emitted artifact is the
    // committed file's bytes rather than a copy of them that could drift.
    let mut entries = vec![(format!("{SANDBOX_DOWNLOADS_DIR}/{stem}.mkv"), fixture.to_path_buf())];
    for (destination, name, body) in sidecar_set(&stem) {
        let source = sources.join(name);
        std::fs::write(&source, &body)
            .unwrap_or_else(|error| panic!("cannot write '{}': {error}", source.display()));
        entries.push((destination, source));
    }

    let mut manifest = String::new();
    for (destination, source) in entries {
        let _ = writeln!(manifest, "{destination}\t{}", source.display());
    }
    manifest
}

/// The sidecar set the `yt-dlp` stub emits, as `(destination, source name, bytes)`.
///
/// The destination names are the sandbox paths the yt-dlp preset's output
/// template and `--paths` option produce: `downloads/{title} [{id}]__mediapm__`
/// plus yt-dlp's own suffix for each artifact, and `downloads/archive.txt` for
/// the download archive. The demo's hierarchy consumes every one of them, and
/// the contents are the minimum each consumer asserts — see
/// `assert_sidecar_content_expectations`, `assert_sidecar_directory_family_content`
/// and `assert_link_file_content_format` in
/// `src/mediapm/examples/mediapm_demo_online.rs` for the assertions each body
/// satisfies.
fn sidecar_set(stem: &str) -> Vec<(String, &'static str, Vec<u8>)> {
    let destination = |suffix: &str| format!("{SANDBOX_DOWNLOADS_DIR}/{stem}{suffix}");
    vec![
        (destination(".en.vtt"), "subtitles.en.vtt", subtitles()),
        (destination(".png"), "thumbnail.png", thumbnail()),
        (destination(".description"), "description.txt", description()),
        (destination(".info.json"), "info.json", info_json()),
        (destination(".url"), "link.url", internet_shortcut()),
        (destination(".webloc"), "link.webloc", webloc()),
        (destination(".desktop"), "link.desktop", desktop_entry()),
        (format!("{SANDBOX_DOWNLOADS_DIR}/archive.txt"), "archive.txt", archive()),
    ]
}

/// The emitted subtitle track: a `WebVTT` document naming its language.
///
/// A `YouTube` auto-caption track starts with `WEBVTT` and carries the
/// `Kind: captions` and `Language: en` header lines, which is exactly what the
/// demo asserts before it checks the `en` language is the one the document
/// asked for.
fn subtitles() -> Vec<u8> {
    concat!(
        "WEBVTT\n",
        "Kind: captions\n",
        "Language: en\n",
        "\n",
        "00:00:00.000 --> 00:00:04.000\n",
        "We're no strangers to love\n",
        "\n",
        "00:00:04.000 --> 00:00:08.000\n",
        "Never gonna give you up\n",
    )
    .as_bytes()
    .to_vec()
}

/// The emitted thumbnail: a two-by-two PNG.
///
/// The bytes are a real PNG rather than a text body with an image name, because
/// the demo validates the image magic bytes of every thumbnail it materializes.
/// The dimensions do not matter: nothing reads them.
fn thumbnail() -> Vec<u8> {
    vec![
        137, 80, 78, 71, 13, 10, 26, 10, 0, 0, 0, 13, 73, 72, 68, 82, 0, 0, 0, 2, 0, 0, 0, 2, 8, 6,
        0, 0, 0, 114, 182, 13, 36, 0, 0, 0, 17, 73, 68, 65, 84, 120, 156, 99, 248, 207, 192, 240,
        31, 132, 25, 96, 12, 0, 71, 202, 7, 249, 103, 89, 110, 183, 0, 0, 0, 0, 73, 69, 78, 68,
        174, 66, 96, 130,
    ]
}

/// The emitted description: upstream's own description text.
///
/// Only its non-emptiness is asserted, because upstream owns the text.
fn description() -> Vec<u8> {
    format!("{PROVIDER_TITLE}\n\n{SOURCE_URL}\n").into_bytes()
}

/// The emitted `info.json`: the fields the demo reads out of it.
///
/// `id`, `extractor`, `webpage_url`, `upload_date` and `duration` are the fields
/// `assert_sidecar_content_expectations` checks; `title` is the field the demo
/// reads as the provider title, so it carries [`PROVIDER_TITLE`] rather than the
/// canonical title the tagging steps write.
fn info_json() -> Vec<u8> {
    serde_json::json!({
        "id": VIDEO_ID,
        "title": PROVIDER_TITLE,
        "extractor": "youtube",
        "extractor_key": "Youtube",
        "webpage_url": SOURCE_URL,
        "upload_date": "19870727",
        "duration": 10.007,
        "format_id": "251",
        "ext": "mkv",
    })
    .to_string()
    .into_bytes()
}

/// The emitted `.url`: an `InternetShortcut` block pointing at the source.
fn internet_shortcut() -> Vec<u8> {
    format!("[InternetShortcut]\nURL={SOURCE_URL}\n").into_bytes()
}

/// The emitted `.webloc`: the property list macOS reads as a URL bookmark.
fn webloc() -> Vec<u8> {
    concat!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n",
        "<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" ",
        "\"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n",
        "<plist version=\"1.0\">\n",
        "<dict>\n",
        "\t<key>URL</key>\n",
        "\t<string>https://www.youtube.com/watch?v=dQw4w9WgXcQ</string>\n",
        "</dict>\n",
        "</plist>\n",
    )
    .as_bytes()
    .to_vec()
}

/// The emitted `.desktop`: the desktop entry a Linux file manager reads.
fn desktop_entry() -> Vec<u8> {
    format!("[Desktop Entry]\nEncoding=UTF-8\nType=Link\nName={PROVIDER_TITLE}\nURL={SOURCE_URL}\n")
        .into_bytes()
}

/// The emitted download archive: one line per downloaded id.
///
/// The archive is what makes yt-dlp skip a re-download, and the demo asserts
/// only that it holds non-empty text.
fn archive() -> Vec<u8> {
    format!("youtube {VIDEO_ID}\n").into_bytes()
}

/// The tag the mocked rsgain release reports.
const RSGAIN_TAG: &str = "v3.7.0";

/// The tag the mocked sd release reports.
const SD_TAG: &str = "v1.1.0";

/// The architecture label the provider resolves for this host.
fn provider_host_arch() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "aarch64",
        _ => "x86_64",
    }
}

/// Whether `os` is the OS label this host runs.
fn is_host_os(os: &str) -> bool {
    os == crate::stub_payload::host_os()
}

/// Returns the file name the provider's `find_os_executable` resolves in a slot.
fn slot_executable_name(tool: &str, slot: &str) -> String {
    if slot == "windows" { format!("{tool}.exe") } else { tool.to_string() }
}

/// The wrapper directory an upstream archive is rooted at, if it has one.
fn archive_root(tool: &str, slot: &str) -> Option<String> {
    let rsgain_version = RSGAIN_TAG.strip_prefix('v').unwrap_or(RSGAIN_TAG);
    match (tool, slot) {
        ("ffmpeg", "windows" | "linux") => Some("ffmpeg-8.0".to_string()),
        ("rsgain", "windows") => Some(format!("rsgain-{rsgain_version}-win64")),
        ("rsgain", "macos") => Some(format!("rsgain-{rsgain_version}-macOS-x86_64")),
        ("rsgain", "linux") => Some(format!("rsgain-{rsgain_version}-Linux")),
        ("sd", "windows") => Some(format!("sd-{SD_TAG}-x86_64-pc-windows-msvc")),
        ("sd", "macos") => Some(format!("sd-{SD_TAG}-{}-apple-darwin", provider_host_arch())),
        ("sd", "linux") => Some(format!("sd-{SD_TAG}-x86_64-unknown-linux-gnu")),
        _ => None,
    }
}

/// Packs one OS slot's entries.
fn slot_entries(tool: &str, slot: &str, stub: Option<&[u8]>) -> Vec<StubEntry> {
    let body = match stub {
        Some(stub) => stub.to_vec(),
        None => format!("{tool} stub for {slot}\n").into_bytes(),
    };
    let name = match archive_root(tool, slot) {
        Some(root) => format!("{root}/{}", slot_executable_name(tool, slot)),
        None => slot_executable_name(tool, slot),
    };
    vec![StubEntry::executable(name, body)]
}

type StubPayloadKey = (String, String, String);
type StubPayloadCache = Mutex<BTreeMap<StubPayloadKey, Vec<u8>>>;

/// Cache of packed stub payload bytes keyed by tool/OS/arch.
///
/// Provisioning repeats the same (tool, os, arch) payload across many tests;
/// packing reads the stub binary and builds an archive, so the result is cached
/// per process and cloned at the boundary.
static STUB_PAYLOAD_CACHE: OnceLock<StubPayloadCache> = OnceLock::new();

/// Builds stub payload bytes for `tool_id` on (`os`, `arch`).
///
/// The bytes match the container/entry shape the mock upstream serves for that
/// tool, so provisioner extraction works the same way. Host-platform payloads
/// carry the real stub tool binary when available; non-host payloads carry a
/// small deterministic placeholder.
///
/// # Errors
///
/// Returns an error when the stub tool binary cannot be read or the requested
/// tool/container shape is unsupported.
pub fn stub_payload_bytes_for(tool_id: &str, os: &str, arch: &str) -> Result<Vec<u8>, String> {
    let key = (tool_id.to_owned(), os.to_owned(), arch.to_owned());
    let cache = STUB_PAYLOAD_CACHE.get_or_init(|| Mutex::new(BTreeMap::new()));
    if let Some(bytes) = cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&key) {
        return Ok(bytes.clone());
    }
    let bytes = build_stub_payload_bytes_for(tool_id, os, arch)?;
    cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(key, bytes.clone());
    Ok(bytes)
}

fn build_stub_payload_bytes_for(tool_id: &str, os: &str, arch: &str) -> Result<Vec<u8>, String> {
    let stub = std::fs::read(crate::stub_tool::stub_tool_path())
        .map_err(|e| format!("read stub tool: {e}"))?;

    let bytes = match tool_id {
        "yt-dlp" => {
            if is_host_os(os) {
                stub.clone()
            } else {
                format!("yt-dlp stub for {os}\n").into_bytes()
            }
        }
        "deno" => {
            let entries = slot_entries("deno", os, if is_host_os(os) { Some(&stub) } else { None });
            PayloadFormat::Zip.pack(&entries)
        }
        "rsgain" => {
            let format = match os {
                "linux" => PayloadFormat::TarXz,
                _ => PayloadFormat::Zip,
            };
            let entries =
                slot_entries("rsgain", os, if is_host_os(os) { Some(&stub) } else { None });
            format.pack(&entries)
        }
        "sd" => {
            let format = match os {
                "windows" => PayloadFormat::Zip,
                _ => PayloadFormat::TarGz,
            };
            let entries = slot_entries("sd", os, if is_host_os(os) { Some(&stub) } else { None });
            format.pack(&entries)
        }
        "ffmpeg" => match os {
            "windows" | "linux" => {
                let format = match os {
                    "windows" => PayloadFormat::Zip,
                    _ => PayloadFormat::TarXz,
                };
                let entries =
                    slot_entries("ffmpeg", os, if is_host_os(os) { Some(&stub) } else { None });
                format.pack(&entries)
            }
            "macos" => {
                let is_host = is_host_os("macos") && arch == provider_host_arch();
                let entries =
                    slot_entries("ffmpeg", arch, if is_host { Some(&stub) } else { None });
                PayloadFormat::Zip.pack(&entries)
            }
            _ => return Err(format!("unsupported ffmpeg os: {os}")),
        },
        _ => {
            let is_host = is_host_os(os) && arch == provider_host_arch();
            if is_host {
                stub.clone()
            } else {
                format!("stub-payload:{tool_id}:{os}:{arch}").into_bytes()
            }
        }
    };
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The ffmpeg fixture mirrors each archive family's observed shape: the
    /// FFmpeg-Builds slots (Windows, Linux) hold one wrapper directory, while
    /// the macOS slots (canonical arch labels) are flat.
    #[test]
    fn ffmpeg_slot_entries_mirror_each_archive_family_shape() {
        for slot in ["windows", "linux"] {
            let name = slot_entries("ffmpeg", slot, None)[0].name.clone();
            assert!(
                name.starts_with("ffmpeg-8.0/"),
                "{slot} is a rooted FFmpeg-Builds archive: {name}"
            );
        }
        for slot in ["aarch64", "x86_64"] {
            let name = slot_entries("ffmpeg", slot, None)[0].name.clone();
            assert_eq!(name, "ffmpeg", "{slot} is a flat macOS archive");
        }
    }

    /// sd and rsgain assets are single-rooted on every slot, mirroring the
    /// provider's strip-one layout.
    #[test]
    fn sd_and_rsgain_slot_entries_are_single_rooted() {
        for (tool, root) in [("sd", "sd-v1.1.0-"), ("rsgain", "rsgain-3.7.0-")] {
            for slot in ["windows", "macos", "linux"] {
                let name = slot_entries(tool, slot, None)[0].name.clone();
                assert!(name.starts_with(root), "{tool} {slot} keeps its archive root: {name}");
            }
        }
    }

    /// A slot's entry carries the executable name that slot's own OS gives the tool.
    ///
    /// The mocked payloads stand in for the assets upstream serves, so the
    /// Windows slot has to hold `deno.exe` and the unix slots `deno`. Naming
    /// every slot with this host's suffix would leave the Windows slot holding
    /// the plain name on a unix host, which is a shape no upstream asset has.
    #[test]
    fn a_slot_entry_is_named_the_way_its_own_os_names_the_executable() {
        let name = |slot: &str| slot_entries("deno", slot, None)[0].name.clone();

        assert_eq!(name("windows"), "deno.exe", "the Windows slot's entry is the suffixed name");
        assert_eq!(name("linux"), "deno", "the Linux slot's entry is the plain name");
        assert_eq!(name("macos"), "deno", "the macOS slot's entry is the plain name");
        assert_eq!(name("aarch64"), "deno", "a macOS architecture label is not a Windows slot");
    }

    /// Repeated payload generation returns identical bytes and reuses the
    /// process cache so tests do not re-read and re-pack on every call.
    #[test]
    fn stub_payload_bytes_are_cached_and_deterministic() {
        let first = stub_payload_bytes_for("yt-dlp", "linux", "x86_64").expect("payload bytes");
        let second = stub_payload_bytes_for("yt-dlp", "linux", "x86_64").expect("payload bytes");
        assert_eq!(first, second, "cached payload bytes must be deterministic");
        let cache = STUB_PAYLOAD_CACHE
            .get()
            .expect("cache initialized")
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert!(
            cache.contains_key(&("yt-dlp".to_owned(), "linux".to_owned(), "x86_64".to_owned(),)),
            "cache must hold the requested key after lookup"
        );
    }
}

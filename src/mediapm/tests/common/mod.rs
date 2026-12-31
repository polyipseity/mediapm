//! Shared scaffolding for integration tests.

pub(crate) mod stub_upstream;

use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use indicatif::InMemoryTerm;
use mediapm::{MediaPmService, MediaPmState, MediaRuntimeStorage};
use mediapm_cas::CasApi;
use mediapm_conductor::{NickelDocument, decode_document};
use mediapm_utils::progress::{DimensionSource, ProgressTerminal, TestDimensionSource};
use zip::write::FileOptions;

/// Terminal height of a test-drawn terminal, in rows.
const TEST_TERM_ROWS: u16 = 24;
/// Terminal width of a test-drawn terminal, in columns.
const TEST_TERM_COLS: u16 = 80;

/// Builds a live [`ProgressTerminal`] whose draw target is an in-memory grid.
///
/// The default build pairs its gate with the process's real stderr, so a test
/// that lets a sync open its own terminal paints progress frames into the test
/// log. This terminal keeps the production draw path — gate, plan, write,
/// commit — but pairs the gate with an [`InMemoryTerm`] nothing reads, so the
/// run stays silent. A test that asserts frame CONTENTS builds its own
/// terminal with `with_term_like` over a grid it keeps a clone of. Pre-roll
/// capture is given a second in-memory term because the default keeps the
/// pre-roll term on stderr.
pub(crate) fn test_progress_terminal() -> ProgressTerminal {
    let grid = InMemoryTerm::new(TEST_TERM_ROWS, TEST_TERM_COLS);
    let dims = Arc::new(TestDimensionSource::new((TEST_TERM_ROWS, TEST_TERM_COLS)));
    ProgressTerminal::builder()
        .with_term_like(Box::new(grid))
        .with_dim_source(Arc::clone(&dims) as Arc<dyn DimensionSource>)
        .with_pre_roll_capture(Box::new(InMemoryTerm::new(TEST_TERM_ROWS, TEST_TERM_COLS)))
        .with_ticker_enabled(false)
        .capacity(TEST_TERM_ROWS as usize)
        .build()
}

/// Builds a [`SyncProgressOverrides`] whose terminal is an in-memory grid.
///
/// Passed to [`MediaPmService::sync_tools_with_progress_overrides`] by tests
/// that call the tool sync directly. The sync still builds its screen, writes
/// its frames and joins it — the frames just land in a [`InMemoryTerm`]
/// instead of the test log, so the assertion set around the call is untouched
/// while the log stays clean.
pub(crate) fn test_sync_progress_overrides() -> mediapm::SyncProgressOverrides {
    mediapm::SyncProgressOverrides { terminal: Some(test_progress_terminal()), no_progress: false }
}

/// Runs a library sync through an injected in-memory terminal.
///
/// Equivalent to [`MediaPmService::sync_library`] (same options, no observer)
/// except that the sync renders into a memory grid instead of the real stderr,
/// so its frames never reach the test log. The sync still runs every phase.
pub(crate) async fn sync_library_with_test_terminal(
    service: &mut MediaPmService<mediapm_cas::FileSystemCas>,
) -> Result<mediapm::SyncSummary, mediapm::MediaPmError> {
    Box::pin(service.sync_library_with_progress_overrides(
        mediapm::SyncLibraryOptions::default(),
        mediapm::SyncProgressOverrides {
            terminal: Some(test_progress_terminal()),
            no_progress: false,
        },
    ))
    .await
}

/// Loads a `MediaPmDocument` from a persisted `mediapm.ncl` file.
pub(crate) fn read_doc(path: &Path) -> mediapm::MediaPmDocument {
    mediapm::load_mediapm_document(path).expect("mediapm.ncl should load")
}

/// Writes the self-binary stand-ins under `root` and returns the directory
/// to pass as `self_binary_dir_override`.
///
/// A tool sync provisions the `mediapm` executable itself for every supported
/// platform, resolving one release-layout sibling per platform under
/// `libexec/mediapm/` beside the running binary. Integration tests run the real
/// provisioner (the in-crate fallback is `cfg(test)`-only, and this is a
/// separate crate), so the service reads generated stand-ins from this
/// directory, shaped exactly like an installation. The platform list comes from
/// `mediapm`'s matrix, never from a copy here.
pub(crate) fn write_self_binary_fixtures(root: &Path) -> std::path::PathBuf {
    let exe_dir = root.join("self-binary");
    let dir = exe_dir.join("libexec").join("mediapm");
    std::fs::create_dir_all(&dir).expect("create self-binary fixture dir");
    // A root can host more than one service in sequence, so only the
    // stand-ins that are still missing are written.
    let missing: Vec<_> = mediapm::self_binary_spec::platforms()
        .into_iter()
        .filter(|(_, _, name)| !dir.join(name).is_file())
        .collect();
    if !missing.is_empty() {
        mediapm_test_support::write_self_binary_fixtures(&dir, &missing)
            .expect("write self-binary fixtures");
    }
    exe_dir
}

/// Creates a `MediaPmService` with hermetic cache/config overrides: a fresh
/// artifact root plus dedicated cache and config dirs, so sync never touches the
/// real OS user cache or config. The cache root is returned alongside the
/// service so callers can inspect the initialized cache files. The caller owns
/// the returned service and must await `MediaPmService::shutdown` before
/// dropping it.
pub(crate) async fn service_with_cache(
    mut runtime: MediaRuntimeStorage,
) -> Result<
    (
        MediaPmService<mediapm_cas::FileSystemCas>,
        mediapm_utils::temp::ManagedTempDir,
        mediapm_utils::temp::ManagedTempDir,
    ),
    mediapm::MediaPmError,
> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let cache_root = mediapm_utils::temp::cache_dir().expect("cache tempdir");
    runtime.user_cache_dir_override = Some(cache_root.path().to_path_buf());
    runtime.user_config_dir_override = Some(cache_root.path().join("user-config"));
    runtime.self_binary_dir_override = Some(write_self_binary_fixtures(root.path()));
    let service =
        MediaPmService::new_fs_at_with_runtime_storage_overrides(root.path(), runtime).await?;
    Ok((service, root, cache_root))
}

/// Creates a filesystem service rooted at a fresh temp artifact dir.
///
/// The returned `ManagedTempDir` must be kept alive alongside the service (dropping
/// it deletes the workspace); config-only tests can bind it to `_root`. The
/// caller owns the returned service and must await `MediaPmService::shutdown`
/// before dropping it.
pub(crate) async fn service_in_tempdir() -> Result<
    (MediaPmService<mediapm_cas::FileSystemCas>, mediapm_utils::temp::ManagedTempDir),
    mediapm::MediaPmError,
> {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let runtime = MediaRuntimeStorage {
        user_config_dir_override: Some(root.path().join("user-config")),
        self_binary_dir_override: Some(write_self_binary_fixtures(root.path())),
        ..MediaRuntimeStorage::default()
    };
    let service =
        MediaPmService::new_fs_at_with_runtime_storage_overrides(root.path(), runtime).await?;
    Ok((service, root))
}

/// Creates a filesystem service whose tool download cache lives inside the
/// workspace root, so parallel tests never contend on the OS-level cache.
/// `hierarchy_root_dir` optionally points the hierarchy materializer at a
/// subdirectory of the artifact root (mirrors the demo-online layout). The
/// caller owns the returned service and must await `MediaPmService::shutdown`
/// before dropping it.
pub(crate) async fn service_at(
    root: &Path,
    hierarchy_root_dir: Option<&str>,
) -> Result<MediaPmService<mediapm_cas::FileSystemCas>, mediapm::MediaPmError> {
    let mut runtime_storage = MediaRuntimeStorage {
        user_cache_dir_override: Some(root.join("tool-cache")),
        user_config_dir_override: Some(root.join("tool-cache/user-config")),
        self_binary_dir_override: Some(write_self_binary_fixtures(root)),
        ..MediaRuntimeStorage::default()
    };
    if let Some(hierarchy_root_dir) = hierarchy_root_dir {
        runtime_storage.paths.mediapm_hierarchy_root_dir =
            mediapm_utils::Value::Resolved::Explicit(std::path::PathBuf::from(hierarchy_root_dir));
    }
    MediaPmService::new_fs_at_with_runtime_storage_overrides(root, runtime_storage).await
}

/// Builds an in-memory zip archive from name/content pairs.
pub(crate) fn make_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut buffer = std::io::Cursor::new(Vec::new());
    let mut zip = zip::ZipWriter::new(&mut buffer);
    for (name, data) in entries {
        zip.start_file::<&str, ()>(*name, FileOptions::default()).expect("zip entry");
        zip.write_all(data).expect("zip bytes");
    }
    zip.finish().expect("zip finish");
    buffer.into_inner()
}

/// Writes `payload` into the service's CAS and returns the content hash,
/// mapping CAS errors to a `Workflow` error carrying `label`.
pub(crate) async fn seed_cas(
    service: &MediaPmService<mediapm_cas::FileSystemCas>,
    payload: Bytes,
    label: &str,
) -> Result<mediapm_cas::Hash, mediapm::MediaPmError> {
    let cas = service.conductor().cas().clone();
    cas.put(payload)
        .await
        .map_err(|e| mediapm::MediaPmError::Workflow(format!("seed {label}: {e}")))
}

/// Reads and decodes the machine-generated conductor document after a sync.
pub(crate) fn read_generated_doc(
    service: &MediaPmService<mediapm_cas::FileSystemCas>,
) -> NickelDocument {
    let bytes = std::fs::read(&service.paths().conductor_generated_ncl)
        .expect("conductor.generated.ncl should be readable");
    decode_document(&bytes).expect("valid Nickel document")
}

/// Reads `state.json` after a sync.
///
/// # Panics
///
/// Panics when `state.json` is missing or does not decode. Every caller runs it
/// on a service that just completed a sync, which writes the file.
///
/// Production reads this file through [`mediapm::load_mediapm_state_document`].
/// This decodes through the versioned wire format, so a malformed file fails
/// with the decode error rather than a loader-level fallback.
pub(crate) fn read_state(service: &MediaPmService<mediapm_cas::FileSystemCas>) -> MediaPmState {
    let bytes = std::fs::read(&service.paths().mediapm_state_json).expect("state.json after sync");
    let value: serde_json::Value =
        serde_json::from_slice(&bytes).expect("state.json is valid JSON");
    mediapm::state::ser::from_json_value(value).expect("state.json deserializes")
}

//! Tests for per-OS self-binary payload resolution/provisioning (T8, D12, R79).

use super::*;
use std::collections::BTreeMap;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;

use mediapm_platforms::PLATFORMS;
use sha2::Digest;

fn write_fake_binary(path: &Path, contents: &[u8]) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("mkdir");
    }
    std::fs::write(path, contents).expect("write fake binary");
    #[cfg(unix)]
    {
        let mut perms = std::fs::metadata(path).expect("meta").permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(path, perms).expect("chmod");
    }
}

/// The payload directory the installed layout resolves from `exe_dir`.
fn payload_dir(exe_dir: &Path) -> PathBuf {
    exe_dir.join("libexec").join("mediapm")
}

#[test]
fn installed_layout_discovers_mediapm_os_arch_siblings() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let bin_dir = tmp.path().join("bin");
    std::fs::create_dir_all(&bin_dir).expect("bin dir");
    // current_exe() stand-in: any file inside the install bin.
    let current_exe = bin_dir.join("mediapm");
    write_fake_binary(&current_exe, b"host");

    let macos_name = "mediapm-macos-aarch64";
    let payload_dir = bin_dir.join("libexec").join("mediapm");
    write_fake_binary(&payload_dir.join("mediapm-linux-x86_64"), b"linux-bytes");
    write_fake_binary(&payload_dir.join(macos_name), b"macos-bytes");
    write_fake_binary(&payload_dir.join("mediapm-windows-x86_64.exe"), b"windows-bytes");

    let resolved = resolve_self_binary_platforms(&current_exe).expect("resolves");
    assert_eq!(resolved.len(), 3);
    assert_eq!(resolved[0].platform.os, "linux");
    assert_eq!(resolved[0].source_path, payload_dir.join("mediapm-linux-x86_64"));
    assert_eq!(resolved[1].platform.os, "macos");
    assert_eq!(resolved[1].source_path, payload_dir.join(macos_name));
    assert_eq!(resolved[2].platform.os, "windows");
    assert_eq!(resolved[2].source_path, payload_dir.join("mediapm-windows-x86_64.exe"));
}

#[cfg(debug_assertions)]
#[test]
fn development_layout_discovers_target_triple_profile_binaries() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    // Simulate running from target/debug/deps/some_test_harness.
    let current_exe = tmp.path().join("target/debug/deps/some_test");
    write_fake_binary(&current_exe, b"host-test");

    let macos_triple = "aarch64-apple-darwin";
    let linux = tmp.path().join("target/x86_64-unknown-linux-gnu/debug/mediapm");
    let macos = tmp.path().join(format!("target/{macos_triple}/debug/mediapm"));
    let windows = tmp.path().join("target/x86_64-pc-windows-msvc/debug/mediapm.exe");
    write_fake_binary(&linux, b"linux");
    write_fake_binary(&macos, b"macos");
    write_fake_binary(&windows, b"windows");

    let resolved = resolve_self_binary_platforms(&current_exe).expect("resolves");
    assert_eq!(resolved[0].source_path, linux);
    assert_eq!(resolved[1].source_path, macos);
    assert_eq!(resolved[2].source_path, windows);
}

#[cfg(debug_assertions)]
#[test]
fn missing_platform_errors_naming_both_candidates_and_build_command() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let current_exe = tmp.path().join("target/release/mediapm");
    write_fake_binary(&current_exe, b"host");
    // Provide only linux and macos; windows missing.
    let bin_dir = tmp.path().join("target/release");
    let payload_dir = payload_dir(&bin_dir);
    write_fake_binary(&payload_dir.join("mediapm-linux-x86_64"), b"linux");
    write_fake_binary(&payload_dir.join("mediapm-macos-aarch64"), b"macos");

    let err = resolve_self_binary_platforms(&current_exe).expect_err("windows missing");
    let msg = err.source.to_string();
    assert!(msg.contains("windows"), "names platform: {msg}");
    assert!(msg.contains("mediapm-windows-x86_64.exe"), "names installed sibling candidate: {msg}");
    assert!(msg.contains("x86_64-pc-windows-msvc"), "names development target candidate: {msg}");
    assert!(
        msg.contains("cargo build --release --target x86_64-pc-windows-msvc"),
        "names exact build command: {msg}"
    );
}

#[test]
fn release_error_names_only_the_production_candidate() {
    let installed = Path::new("/opt/mediapm/bin/libexec/mediapm/mediapm-windows-x86_64.exe");
    let message = missing_self_binary_message(PLATFORMS[2], installed, None);

    assert!(message.contains("libexec/mediapm/mediapm-windows-x86_64.exe"), "{message}");
    assert!(
        !message.contains("development"),
        "a release build never names a dev candidate: {message}"
    );
    assert!(
        !message.contains("target/"),
        "a release build never names a target directory: {message}"
    );
    assert_eq!(
        message.matches("mediapm-windows-x86_64.exe").count(),
        1,
        "the production path appears once: {message}"
    );
    assert!(
        message.contains("cargo build --release --target x86_64-pc-windows-msvc"),
        "names the build command: {message}"
    );
}

#[test]
fn debug_error_names_the_development_candidate_as_never_production() {
    let installed = Path::new("/opt/mediapm/bin/libexec/mediapm/mediapm-windows-x86_64.exe");
    let development = Path::new("/workspace/target/x86_64-pc-windows-msvc/debug/mediapm.exe");
    let message = missing_self_binary_message(PLATFORMS[2], installed, Some(development));

    assert!(message.contains("development-only"), "marks the candidate: {message}");
    assert!(message.contains("never production"), "says it is not a production source: {message}");
    assert!(message.contains("debug/mediapm.exe"), "names the target candidate: {message}");
}

/// The profile is the argument, so one test build asserts both arms: a debug
/// build consults the development candidate, a release build never does.
#[test]
fn candidate_selection_consults_development_only_in_a_debug_build() {
    let exe = Path::new("/workspace/target/x86_64-unknown-linux-gnu/debug/mediapm");
    let installed = Path::new(
        "/workspace/target/x86_64-unknown-linux-gnu/debug/libexec/mediapm/mediapm-linux-x86_64",
    );
    let development = PathBuf::from("/workspace/target/x86_64-unknown-linux-gnu/debug/mediapm");

    let (debug_installed, debug_development) =
        self_binary_candidates_for(PLATFORMS[0], exe, BuildProfile::Debug);
    assert_eq!(debug_installed, installed);
    assert_eq!(debug_development, Some(development));

    let (release_installed, release_development) =
        self_binary_candidates_for(PLATFORMS[0], exe, BuildProfile::Release);
    assert_eq!(release_installed, installed);
    assert_eq!(release_development, None, "a release build never consults the target directory");
}

#[test]
fn per_platform_table_drives_content_map_and_os_exec_paths_from_one_source() {
    let platforms = PLATFORMS;
    assert_eq!(platforms.len(), 3);
    assert_eq!(platforms[0].content_key(), "linux/mediapm");
    assert_eq!(platforms[0].exec_name(), "mediapm");
    assert_eq!(platforms[2].content_key(), "windows/mediapm.exe");
    assert_eq!(platforms[2].exec_name(), "mediapm.exe");
    // macOS key is flat (os/mediapm) regardless of arch (D12).
    assert_eq!(platforms[1].os, "macos");
    assert_eq!(platforms[1].content_key(), "macos/mediapm");
    assert_eq!(platforms[1].exec_name(), "mediapm");
}

#[tokio::test]
async fn end_to_end_sync_with_three_fixture_binaries_yields_three_hashes_and_exec_paths() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let bin_dir = tmp.path().join("bin");
    std::fs::create_dir_all(&bin_dir).expect("bin dir");
    let payload_dir = payload_dir(&bin_dir);
    write_fake_binary(&payload_dir.join("mediapm-linux-x86_64"), b"linux-payload");
    write_fake_binary(&payload_dir.join("mediapm-macos-aarch64"), b"macos-payload");
    write_fake_binary(&payload_dir.join("mediapm-windows-x86_64.exe"), b"windows-payload");

    // The override is this test's own fixture dir; no process env is touched.
    let cas_dir = tmp.path().join("cas");
    std::fs::create_dir_all(&cas_dir).expect("cas dir");
    let cas = mediapm_cas::FileSystemCas::open(&cas_dir).await.expect("open cas");

    let payload = provision_self_binary_payload(&cas, Some(&bin_dir)).await.expect("provisions");

    assert_eq!(
        payload.content_map.len(),
        PLATFORMS.len() + 1,
        "one entry per platform plus the payload README: {:?}",
        payload.content_map
    );
    assert_eq!(
        payload.os_exec_paths.len(),
        3,
        "one exec path per platform: {:?}",
        payload.os_exec_paths
    );
    assert!(payload.content_map.contains_key("linux/mediapm"));
    assert!(payload.content_map.contains_key("macos/mediapm"));
    assert!(payload.content_map.contains_key("windows/mediapm.exe"));
    assert_eq!(payload.os_exec_paths.get("linux").map(String::as_str), Some("mediapm"));
    assert_eq!(payload.os_exec_paths.get("macos").map(String::as_str), Some("mediapm"));
    assert_eq!(payload.os_exec_paths.get("windows").map(String::as_str), Some("mediapm.exe"));

    // Distinct hashes: different bytes per platform, plus the README.
    let hashes: std::collections::BTreeSet<_> = payload.content_map.values().cloned().collect();
    assert_eq!(
        hashes.len(),
        PLATFORMS.len() + 1,
        "each platform binary and the README must hash distinctly: {:?}",
        payload.content_map
    );

    // Keys and os_exec_paths come from the same platform table (R79): same OS set.
    let key_oses: std::collections::BTreeSet<_> = payload
        .content_map
        .keys()
        .filter(|key| key.as_str() != PAYLOAD_README_FILE_NAME)
        .map(|k| k.split('/').next().unwrap().to_string())
        .collect();
    let exec_oses: std::collections::BTreeSet<_> = payload.os_exec_paths.keys().cloned().collect();
    assert_eq!(key_oses, exec_oses, "content_map and os_exec_paths must cover same OS set");
}

#[test]
fn target_profile_from_exe_detects_custom_profile_under_target_triple() {
    let exe = Path::new("/workspace/target/x86_64-unknown-linux-gnu/release-lto/mediapm");
    assert_eq!(super::target_profile_from_exe(exe).as_deref(), Some("release-lto"));
}

#[test]
fn two_platform_map_is_refused() {
    // Mirror the production invariant (all_platform.rs asserts the same
    // against the real document): a self-binary content map must cover all 3
    // OS slots.
    let two: BTreeMap<String, String> = BTreeMap::from([
        ("linux/mediapm".to_string(), "blake3:a".to_string()),
        ("macos/mediapm".to_string(), "blake3:b".to_string()),
    ]);
    let missing = ["linux", "macos", "windows"]
        .into_iter()
        .filter(|os| !two.keys().any(|k| k.starts_with(&format!("{os}/"))))
        .collect::<Vec<_>>();
    assert_eq!(missing, vec!["windows"], "a two-platform map must be detected as missing a slot");
}

/// Stages the three-platform payload set and provisions it into `cas`.
///
/// Any in-matrix entry answers the host check; staging itself does not depend
/// on which one, so this runs on an out-of-matrix host too.
async fn provision_fixture_payload(bin_dir: &Path, cas: &FileSystemCas) -> FetchedToolPayload {
    write_fake_binary(&bin_dir.join("mediapm"), b"host");
    write_payload_set(bin_dir, |_| false);
    provision_self_binary_payload_with_host(cas, &bin_dir.join("mediapm"), Some(&PLATFORMS[0]))
        .await
        .expect("an in-matrix host stages every platform payload")
}

/// Reads the payload README back out of the CAS through its content-map entry.
async fn readme_text(payload: &FetchedToolPayload, cas: &FileSystemCas) -> String {
    let hash = payload
        .content_map
        .get(mediapm_conductor::tools::PAYLOAD_README_FILE_NAME)
        .expect("README.md is recorded in the content map")
        .parse::<Hash>()
        .expect("the README content-map entry is a valid hash");
    let bytes = cas.get(hash).await.expect("the README is stored in the CAS");
    String::from_utf8(bytes.to_vec()).expect("the README is UTF-8")
}

/// The self-binary payload documents itself like a downloaded one: one README
/// at the payload root, inside the content map, tabulating every platform
/// asset's SHA-256 and the release layout it came from.
#[tokio::test]
async fn self_binary_payload_readme_tabulates_every_platform_asset() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let bin_dir = tmp.path().join("bin");
    std::fs::create_dir_all(&bin_dir).expect("bin dir");
    let cas_dir = tmp.path().join("cas");
    std::fs::create_dir_all(&cas_dir).expect("cas dir");
    let cas = mediapm_cas::FileSystemCas::open(&cas_dir).await.expect("open cas");

    let payload = provision_fixture_payload(&bin_dir, &cas).await;

    assert_eq!(
        payload.content_map.len(),
        PLATFORMS.len() + 1,
        "one entry per platform plus the payload README: {:?}",
        payload.content_map
    );
    assert_eq!(payload.os_exec_paths.len(), PLATFORMS.len(), "one exec path per platform");

    let readme = readme_text(&payload, &cas).await;
    let mut expected_rows = Vec::new();
    for platform in PLATFORMS {
        let bytes = std::fs::read(payload_dir(&bin_dir).join(platform.release_name()))
            .expect("the fixture payload is on disk");
        let sha256 = format!("{:x}", sha2::Sha256::digest(&bytes));
        expected_rows.push(format!(
            "| {} | {} | {} |",
            platform.content_key(),
            sha256,
            platform.release_name()
        ));
    }
    let table_rows: Vec<&str> = readme
        .lines()
        .filter(|line| line.starts_with("| ") && !line.starts_with("| path "))
        .filter(|line| !line.starts_with("| ---"))
        .collect();
    assert_eq!(
        table_rows, expected_rows,
        "the table lists exactly the three platform keys with their hashes in matrix order:\n{readme}"
    );

    // Pin the complete bytes, not just the table: the provenance paragraph is
    // shared with the downloaded producer except for the source-column
    // sentence, which must name the release layout here.
    let expected = format!(
        "# mediapm tool payload: mediapm\n\n## Assets\n\n\
         | path | sha256 | source |\n| --- | --- | --- |\n{}\n\n\
         ## Provenance\n\n\
         Provisioned by `mediapm tool sync` from the sources above; a warm sync may\n\
         serve these bytes from the content cache instead of fetching them. The source\n\
         column names the release layout each asset was staged from. Each hash is the\n\
         SHA-256 of the stored payload entry: a `{{os}}/` row is the packed archive mediapm\n\
         materializes, not a file on disk, so this table is not directly consumable by\n\
         `sha256sum -c`. The content map itself addresses entries by BLAKE3.\n\n\
         ## Contents\n\n\
         Managed by mediapm. Editing this file changes the payload content map.\n",
        expected_rows.join("\n")
    );
    assert_eq!(readme, expected, "the self-binary README is pinned byte for byte");

    // The source column names the release layout: no URL, timestamp, or
    // absolute path can leak into the payload identity.
    let date_like = regex::Regex::new(r"\b\d{4}[-/]\d{2}[-/]\d{2}\b|\b\d{2}:\d{2}\b|\b\d{10}\b")
        .expect("valid regex");
    for row in &table_rows {
        assert!(!row.contains("://"), "the source column is not a URL: {row}");
        assert!(!row.contains(" / "), "the source column is not an absolute path: {row}");
        assert!(!date_like.is_match(row), "the source column carries no timestamp: {row}");
    }
}

/// The README is a pure function of the payload: two provisions of the same
/// fixture produce the same bytes and the same content map.
#[tokio::test]
async fn self_binary_payload_readme_is_byte_identical_across_two_runs() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let bin_dir = tmp.path().join("bin");
    std::fs::create_dir_all(&bin_dir).expect("bin dir");
    let cas_dir = tmp.path().join("cas");
    std::fs::create_dir_all(&cas_dir).expect("cas dir");
    let cas = mediapm_cas::FileSystemCas::open(&cas_dir).await.expect("open cas");

    let first = provision_fixture_payload(&bin_dir, &cas).await;
    let second = provision_fixture_payload(&bin_dir, &cas).await;

    assert_eq!(
        readme_text(&first, &cas).await,
        readme_text(&second, &cas).await,
        "the README bytes are a pure function of the payload"
    );
    assert_eq!(first.content_map, second.content_map, "the content map does not churn");
    assert_eq!(first.os_exec_paths, second.os_exec_paths, "no executable path churns");
}

/// Staged payloads for every platform, shimmed where `shim` selects.
fn write_payload_set(bin_dir: &Path, shim: impl Fn(Platform) -> bool) {
    let payload_dir = payload_dir(bin_dir);
    for platform in PLATFORMS {
        let path = payload_dir.join(platform.release_name());
        let contents = if shim(platform) {
            format!("mediapm-shim v1\nos={}\narch={}\n", platform.os, platform.arch)
        } else {
            format!("{}-payload", platform.os)
        };
        write_fake_binary(&path, contents.as_bytes());
    }
}

#[test]
fn a_shim_is_refused_for_any_platform_sharing_the_host_os() {
    // The macOS entry is fixed to aarch64, so on an x86_64 macOS host no entry
    // is the host entry yet a macOS shim still cannot run: the OS decides.
    let macos = PLATFORMS[1];
    let linux = PLATFORMS[0];
    let windows = PLATFORMS[2];
    assert!(shim_is_refused(macos, "macos"), "a macOS shim is refused on a mac");
    assert!(shim_is_refused(linux, "linux"), "a linux shim is refused on linux");
    assert!(shim_is_refused(windows, "windows"), "a windows shim is refused on windows");
    assert!(!shim_is_refused(macos, "linux"), "a macOS shim is payload on linux");
    assert!(!shim_is_refused(windows, "macos"), "a windows shim is payload on macOS");
}

/// A shim staged for the host OS must never be executed as the payload.
#[tokio::test]
async fn host_os_shim_is_refused_as_an_executable() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let bin_dir = tmp.path().join("bin");
    std::fs::create_dir_all(&bin_dir).expect("bin dir");
    let fake_exe = bin_dir.join("mediapm");
    write_fake_binary(&fake_exe, b"host");
    write_payload_set(&bin_dir, |platform| platform.os == std::env::consts::OS);

    let cas_dir = tmp.path().join("cas");
    std::fs::create_dir_all(&cas_dir).expect("cas dir");
    let cas = mediapm_cas::FileSystemCas::open(&cas_dir).await.expect("open cas");

    // Any in-matrix entry stands in for the host: the shim check keys off the
    // host OS, and this keeps the test runnable on an out-of-matrix host.
    let error = provision_self_binary_payload_with_host(&cas, &fake_exe, Some(&PLATFORMS[0]))
        .await
        .expect_err("a host-OS shim must be refused before it can run");
    let message = error.source.to_string();

    assert!(message.contains("example shim invoked as an executable"), "names the shim: {message}");
    assert!(message.contains("cargo platforms build"), "names the fix: {message}");
    assert!(
        message.contains(&format!("{} host", std::env::consts::OS)),
        "names the host to build it on: {message}"
    );
}

/// A shim staged for a foreign OS is ordinary payload; only the host OS runs it.
#[tokio::test]
async fn foreign_os_shim_is_accepted_as_an_executable() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let bin_dir = tmp.path().join("bin");
    std::fs::create_dir_all(&bin_dir).expect("bin dir");
    let fake_exe = bin_dir.join("mediapm");
    write_fake_binary(&fake_exe, b"host");
    write_payload_set(&bin_dir, |platform| platform.os != std::env::consts::OS);

    let cas_dir = tmp.path().join("cas");
    std::fs::create_dir_all(&cas_dir).expect("cas dir");
    let cas = mediapm_cas::FileSystemCas::open(&cas_dir).await.expect("open cas");

    let payload = provision_self_binary_payload_with_host(&cas, &fake_exe, Some(&PLATFORMS[0]))
        .await
        .expect("a foreign-OS shim is payload, not the running executable");
    assert_eq!(
        payload.content_map.len(),
        PLATFORMS.len() + 1,
        "one entry per platform plus the payload README"
    );
}

/// An out-of-matrix host owns no payload: staging must fail before reading any
/// binary, naming the host and the matrix.
#[tokio::test]
async fn out_of_matrix_host_fails_fast_naming_the_host() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let bin_dir = tmp.path().join("bin");
    std::fs::create_dir_all(&bin_dir).expect("bin dir");
    let fake_exe = bin_dir.join("mediapm");
    write_fake_binary(&fake_exe, b"host");
    // No platform payloads on purpose: the host check must run before
    // resolution, so a missing-binary error would prove it did not.

    let cas_dir = tmp.path().join("cas");
    std::fs::create_dir_all(&cas_dir).expect("cas dir");
    let cas = mediapm_cas::FileSystemCas::open(&cas_dir).await.expect("open cas");

    let error = provision_self_binary_payload_with_host(&cas, &fake_exe, None)
        .await
        .expect_err("an out-of-matrix host owns no payload");
    assert_eq!(error.phase, ProvisionPhase::Fetch, "fails in the fetch phase");
    let message = error.source.to_string();

    let host = format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH);
    assert!(message.contains(&host), "names the host {host}: {message}");
    assert!(message.contains("platform matrix"), "names the matrix: {message}");
    assert!(message.contains("build from source"), "names the fix: {message}");
}

/// The in-matrix answer is unchanged: all three platform payloads are staged.
#[tokio::test]
async fn in_matrix_host_stages_all_platform_payloads() {
    let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
    let bin_dir = tmp.path().join("bin");
    std::fs::create_dir_all(&bin_dir).expect("bin dir");
    let fake_exe = bin_dir.join("mediapm");
    write_fake_binary(&fake_exe, b"host");
    write_payload_set(&bin_dir, |_| false);

    let cas_dir = tmp.path().join("cas");
    std::fs::create_dir_all(&cas_dir).expect("cas dir");
    let cas = mediapm_cas::FileSystemCas::open(&cas_dir).await.expect("open cas");

    // Any in-matrix entry answers the host check; staging itself does not
    // depend on which one, so the test runs on an out-of-matrix host too.
    let payload = provision_self_binary_payload_with_host(&cas, &fake_exe, Some(&PLATFORMS[0]))
        .await
        .expect("an in-matrix host stages every platform payload");
    assert_eq!(
        payload.content_map.len(),
        PLATFORMS.len() + 1,
        "one entry per platform plus the payload README"
    );
    assert_eq!(payload.os_exec_paths.len(), 3, "one exec path per platform");
}

/// Precedence is the whole contract: the caller-set override beats the
/// environment hook, which beats the running executable's own directory.
#[test]
fn self_binary_source_dir_prefers_override_then_env_then_exe_sibling() {
    let override_dir = Path::new("/override");
    let env_dir = Path::new("/env");

    assert_eq!(
        self_binary_source_dir(Some(override_dir), Some(env_dir)),
        Some(override_dir),
        "the runtime-storage override wins over the env hook"
    );
    assert_eq!(
        self_binary_source_dir(None, Some(env_dir)),
        Some(env_dir),
        "the env hook wins over the executable's sibling layout"
    );
    assert_eq!(
        self_binary_source_dir(None, None),
        None,
        "no source means the executable's own directory"
    );
}

/// The runtime-storage override wins over `MEDIAPM_SELF_BINARY_DIR` end to end,
/// not only in [`self_binary_source_dir`]'s argument order: the env hook names
/// one fixture and the override another, and the staged payload must carry the
/// override's bytes. Swapping the two arguments at the call site would stage the
/// env fixture's payload and fail this assertion.
#[tokio::test]
async fn self_binary_override_wins_over_the_env_hook() {
    let _env = crate::example_isolation::lock_process_env();
    let env_dir = mediapm_utils::temp::output_dir().expect("env fixture");
    let override_dir = mediapm_utils::temp::output_dir().expect("override fixture");
    let override_payload = b"override-payload";
    for platform in PLATFORMS {
        write_fake_binary(
            &payload_dir(env_dir.path()).join(platform.release_name()),
            b"env-payload",
        );
        write_fake_binary(
            &payload_dir(override_dir.path()).join(platform.release_name()),
            override_payload,
        );
    }

    let cas_dir = mediapm_utils::temp::output_dir().expect("cas dir");
    let cas = mediapm_cas::FileSystemCas::open(cas_dir.path()).await.expect("open cas");

    // SAFETY: the env lock above scopes this process-global mutation.
    unsafe { std::env::set_var(SELF_BINARY_DIR_ENV, env_dir.path()) };
    let result = provision_self_binary_payload(&cas, Some(override_dir.path())).await;
    // SAFETY: same env-lock scope as the set above.
    unsafe { std::env::remove_var(SELF_BINARY_DIR_ENV) };

    if let Some(host) = mediapm_platforms::host(&PLATFORMS).copied() {
        let payload = result.expect("the override fixture stages a payload");
        let expected = format!("blake3:{}", blake3::hash(override_payload).to_hex());
        assert_eq!(
            payload.content_map.get(&host.content_key()),
            Some(&expected),
            "the override's bytes are staged, not the env hook's"
        );
    } else {
        // An out-of-matrix host owns no payload; the matrix check is what this
        // branch pins, and `out_of_matrix_host_fails_fast_naming_the_host`
        // covers its message.
        let error = result.expect_err("an out-of-matrix host owns no payload");
        assert_eq!(error.phase, ProvisionPhase::Fetch);
    }
}

//! Guards that service-owning tests and examples await shutdown.

use std::path::{Path, PathBuf};

use mediapm::{MediaPmPaths, MediaPmService};
use mediapm_conductor::instance_key_secret::{InstanceKeySecretPolicy, ResolvedSecretMode};

/// Recursively collects Rust source files below `root`.
fn rust_files(root: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(root).expect("read source root") {
        let path = entry.expect("source entry").path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

/// Counts literal occurrences of `needle` in `source`.
fn count(source: &str, needle: &str) -> usize {
    source.match_indices(needle).count()
}

/// A keyed boot starts the same background maintenance as an unkeyed one, so
/// its shutdown must quiesce the actor and let the service drop cleanly.
#[tokio::test]
async fn shutdown_after_keyed_boot_leaves_no_live_service() {
    let root = mediapm_utils::temp::output_dir().expect("tempdir");
    let paths = MediaPmPaths::from_root(root.path());
    let policy = InstanceKeySecretPolicy {
        use_secret: true,
        require_generated_format: true,
        force_generate: false,
        force_disable: false,
    };
    let service =
        MediaPmService::open_with_policy(&paths, &policy).await.expect("keyed service opens");
    assert!(matches!(service.conductor().instance_key_mode(), ResolvedSecretMode::Keyed(_)));

    service.shutdown().await.expect("keyed shutdown succeeds");
    drop(service);
}

/// Each literal service owner must have at least one awaited shutdown line.
#[test]
fn service_owners_await_shutdown() {
    let package_root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    rust_files(&package_root.join("src"), &mut files);
    rust_files(&package_root.join("tests"), &mut files);
    rust_files(&package_root.join("examples"), &mut files);

    let mut offenders = Vec::new();
    for path in files {
        let source = std::fs::read_to_string(&path).expect("read Rust source");
        let owners = count(&source, "MediaPmService::new_fs_at(")
            + count(&source, "service_with_cache(")
            + count(&source, "service_in_tempdir(");
        if owners > 0 {
            let distinct_shutdown_lines =
                source.lines().filter(|line| line.contains(".shutdown().await")).count();
            let helper_definition = source.contains("pub(crate) async fn service_with_cache(")
                || source.contains("pub(crate) async fn service_in_tempdir(");
            if !helper_definition && distinct_shutdown_lines < owners {
                offenders.push(format!(
                    "{}: {owners} owners but only {distinct_shutdown_lines} awaited shutdowns",
                    path.display()
                ));
            }
        }
    }

    assert!(offenders.is_empty(), "owners missing awaited shutdown: {offenders:#?}");
}

/// The online demo's body between its signature and the next top-level item.
fn online_demo_body(source: &str) -> &str {
    let start =
        source.find("async fn run_online_demo(").expect("the example defines run_online_demo");
    let end = source
        .find("\nfn media_tool_id_from_conductor_tool_id(")
        .expect("the next top-level item follows run_online_demo");
    &source[start..end]
}

/// An early error still reaches one shutdown before the demo can drop its service.
///
/// The runtime half forces the error before shutdown and catches the drop panic
/// that would otherwise follow. The source half pins the demo's shape: one
/// result holds every branch, and the only shutdown call sits after that result
/// is complete. A return added ahead of the guard fails the source half.
#[tokio::test]
async fn service_shutdown_is_explicit_on_early_error() {
    let dir = mediapm_utils::temp::output_dir().expect("tempdir");
    let service = MediaPmService::new_fs_at(dir.path()).await.expect("service opens");

    let early_error: Result<(), &str> = Err("forced before post-sync assertions");
    let shutdown = service.shutdown().await;
    drop(service);

    assert_eq!(early_error, Err("forced before post-sync assertions"));
    assert!(shutdown.is_ok(), "the guard's shutdown must succeed: {shutdown:?}");

    let source = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/mediapm_demo_online.rs"),
    )
    .expect("read the online demo source");
    let body = online_demo_body(&source);

    let collects_result = body
        .contains("let result: ExampleResult<(DemoRunPaths, PathBuf)> = async {")
        || body.contains("let result: ExampleResult<(DemoRunPaths, PathBuf)> = Box::pin(async {");
    assert!(collects_result, "the demo must collect every branch into one result");
    assert_eq!(
        count(body, ".shutdown().await"),
        1,
        "the demo must call shutdown exactly once: {body}"
    );
    let shutdown_pos = body.find(".shutdown().await").expect("the shutdown call");
    assert!(
        !body[..shutdown_pos].contains("return Err("),
        "no branch may return before the guard: {body}"
    );
    assert!(
        body.contains("reconcile_result_with_shutdown(result, shutdown)"),
        "the demo must reconcile the result with its shutdown through one helper: {body}"
    );
    let test_source = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/mediapm_demo_online.rs"),
    )
    .expect("read the online demo source");
    assert!(
        test_source.contains("shutdown_reconciliation_keeps_the_run_error_in_all_four_cases"),
        "all four result/shutdown combinations need a direct test"
    );
}

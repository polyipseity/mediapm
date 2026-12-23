//! The conductor surface's CAS open takes the merged document's runtime
//! policy: the verify strategy and the reconstructed-bytes cache TTL reach the
//! store `open_configured_cas` builds, and the stated strategy is live.

use mediapm_cas::{CasApi, CasMaintenanceApi, ConfiguredCas};
use mediapm_conductor::RuntimeStoragePaths;
use mediapm_conductor::api::PathOverrides;
use mediapm_conductor::cli::open_configured_cas;

/// A document-stated CAS policy reaches the store the CLI opens: the verify
/// strategy and the reconstructed-bytes cache TTL are resolved from the merged
/// documents before the CAS is constructed, and the strategy is live (a
/// tampered payload is caught).
#[tokio::test]
async fn document_cas_policy_reaches_the_cli_store() {
    let dir = mediapm_utils::temp::output_dir().expect("temp dir");
    let conductor_dir = dir.path().join(".conductor");
    std::fs::write(
        dir.path().join("conductor.ncl"),
        concat!(
            "{\n",
            "  version = 12,\n",
            "  tools = {},\n",
            "  workflows = [],\n",
            "  runtime = {\n",
            "    cas = { verify_on_read = { always = true } },\n",
            "    lifecycle = { cas_reconstructed_cache_ttl_seconds = 123 },\n",
            "  },\n",
            "}\n",
        ),
    )
    .expect("write conductor document");
    let paths = RuntimeStoragePaths::resolve_for(&conductor_dir, &PathOverrides::default());
    let (cas, config_paths, _runtime) =
        open_configured_cas(&paths).await.expect("open configured cas");
    assert_eq!(config_paths.len(), 1, "the written document is discovered");
    let ConfiguredCas::FileSystem(store) = cas else {
        panic!("a filesystem store path opens a filesystem store");
    };
    assert_eq!(
        store.reconstructed_cache_ttl(),
        Some(std::time::Duration::from_secs(123)),
        "the configured TTL reaches the reconstructed-bytes cache",
    );

    let data = bytes::Bytes::from(vec![b'C'; 4096]);
    let hash = store.put(data).await.expect("put");
    store.run_maintenance_cycle().await.expect("materialize the payload");
    let full = store.object_path_for_hash(hash).expect("object path");
    let mut permissions = std::fs::metadata(&full).expect("object metadata").permissions();
    #[expect(
        clippy::permissions_set_readonly_false,
        reason = "clearing the read-only attribute is how a test tampers with a committed blob on any platform"
    )]
    permissions.set_readonly(false);
    std::fs::set_permissions(&full, permissions).expect("make the payload writable");
    std::fs::write(&full, b"not the bytes this hash names").expect("tamper the payload");

    let error = store.get(hash).await.expect_err("the Always strategy must catch the tamper");
    assert!(
        matches!(error, mediapm_cas::CasError::CorruptObject { .. }),
        "expected CorruptObject, got {error:?}",
    );
    store.close().await;
}

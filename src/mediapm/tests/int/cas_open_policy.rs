//! The runtime CAS policy reaches the store the service opens: a
//! document-stated verify strategy is live and the reconstructed-bytes cache
//! TTL is the configured one.

use bytes::Bytes;

use mediapm::{MediaPmService, load_mediapm_document, save_mediapm_document};
use mediapm_cas::{CasApi, CasMaintenanceApi, FileSystemCas, Hash};

/// Overwrites a committed blob's bytes, leaving its name (hash) claiming
/// different content, so a verifying read must reject it and an unverifying
/// read serves the replacement.
fn tamper_payload(cas: &FileSystemCas, hash: Hash) {
    let full = cas.object_path_for_hash(hash).expect("object path");
    let mut permissions = std::fs::metadata(&full).expect("object metadata").permissions();
    #[expect(
        clippy::permissions_set_readonly_false,
        reason = "clearing the read-only attribute is how a test tampers with a committed blob on any platform"
    )]
    permissions.set_readonly(false);
    std::fs::set_permissions(&full, permissions).expect("make the payload writable");
    std::fs::write(&full, TAMPERED_BYTES).expect("tamper the payload");
}

/// The bytes [`tamper_payload`] writes over a committed blob.
const TAMPERED_BYTES: &[u8] = b"not the bytes this hash names";

/// A document-stated `always` strategy verifies reads and the configured
/// reconstructed-cache TTL reaches the CAS the conductor runs on.
#[tokio::test]
async fn document_cas_policy_reaches_the_service_store() {
    let root = mediapm_utils::temp::output_dir().expect("artifact dir");
    let service = MediaPmService::new_fs_at(root.path()).await.expect("scaffold");
    service.shutdown().await.expect("scaffold shutdown");
    drop(service);

    let ncl = root.path().join("mediapm.ncl");
    let mut document = load_mediapm_document(&ncl).expect("scaffolded document loads");
    let runtime = document.runtime_mut();
    *runtime.cas_mut() = mediapm_conductor::config::RuntimeCasConfig {
        verify_on_read: mediapm_utils::Value::Resolved::Explicit(
            mediapm_conductor::config::VerifyOnReadConfig {
                always: mediapm_utils::Value::Resolved::Explicit(true),
                ..mediapm_conductor::config::VerifyOnReadConfig::default()
            },
        ),
        ..mediapm_conductor::config::RuntimeCasConfig::default()
    };
    runtime.cas_mut().reconstructed_cache_ttl_seconds =
        mediapm_utils::Value::Resolved::Explicit(123);
    save_mediapm_document(&ncl, &document).expect("stated document saves");

    let service = MediaPmService::new_fs_at(root.path()).await.expect("reopen");
    let cas = service.conductor().cas();
    assert_eq!(
        cas.reconstructed_cache_ttl(),
        Some(std::time::Duration::from_secs(123)),
        "the configured TTL reaches the reconstructed-bytes cache",
    );

    let data = Bytes::from(vec![b'V'; 4096]);
    let hash = cas.put(data).await.expect("put");
    cas.run_maintenance_cycle().await.expect("materialize the payload");
    tamper_payload(cas, hash);

    let error = cas.get(hash).await.expect_err("the Always strategy must catch the tamper");
    assert!(
        matches!(error, mediapm_cas::CasError::CorruptObject { .. }),
        "expected CorruptObject, got {error:?}",
    );

    service.shutdown().await.expect("service shutdown");
}

/// An all-false object is verification off end to end: the document decodes,
/// the service opens with no strategy, and a tampered payload is served as-is
/// instead of falling back to the defaults that would reject it.
#[tokio::test]
async fn all_false_document_serves_a_tampered_payload() {
    let root = mediapm_utils::temp::output_dir().expect("artifact dir");
    let service = MediaPmService::new_fs_at(root.path()).await.expect("scaffold");
    service.shutdown().await.expect("scaffold shutdown");
    drop(service);

    let ncl = root.path().join("mediapm.ncl");
    let mut document = load_mediapm_document(&ncl).expect("scaffolded document loads");
    document.runtime_mut().cas_mut().verify_on_read = mediapm_utils::Value::Resolved::Explicit(
        mediapm_conductor::config::VerifyOnReadConfig::DISABLED,
    );
    save_mediapm_document(&ncl, &document).expect("stated document saves");

    let service = MediaPmService::new_fs_at(root.path()).await.expect("reopen");
    let cas = service.conductor().cas();

    let data = Bytes::from(vec![b'F'; 4096]);
    let hash = cas.put(data).await.expect("put");
    cas.run_maintenance_cycle().await.expect("materialize the payload");
    tamper_payload(cas, hash);

    assert_eq!(
        cas.get(hash).await.expect("all-false verification serves the tampered payload"),
        Bytes::from_static(TAMPERED_BYTES),
        "with every strategy off the read returns the bytes on disk, not the ones the hash names",
    );

    service.shutdown().await.expect("service shutdown");
}

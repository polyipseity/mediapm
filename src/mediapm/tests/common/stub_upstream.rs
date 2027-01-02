//! Thin re-export of shared managed-tool upstream metadata fixtures.
//!
//! The mock mounts version/asset/index metadata only; payload download routes return 404 so the
//! generic stub payload generator supplies bytes.

pub(crate) use mediapm_test_support::mock_upstream::{
    STUB_AUTOBUILD_TAG, STUB_COMMIT_SHA, STUB_DENO_COMMIT_SHA, STUB_MARTIN_RIEDL_BUILD_ID,
    STUB_YT_DLP_TAG, binary_asset,
};
pub(crate) use mediapm_test_support::{MockUpstream, SeamGuard};

/// Mounts metadata for every managed tool's upstream without mounting payload download routes.
pub(crate) async fn mount_managed_tool_metadata(mock: &MockUpstream) {
    mock.mount_managed_tool_metadata().await;
}

/// Starts a mock answering every managed tool's metadata and installs provider seams pointing at it.
///
/// Payload download routes are intentionally absent; tests must install the stub payload generator.
pub(crate) async fn mock_all_managed_tools() -> (MockUpstream, SeamGuard<'static>) {
    let mock = MockUpstream::start().await;
    mount_managed_tool_metadata(&mock).await;
    let seams = mock.all_seams(mediapm::example_isolation::env_lock());
    (mock, seams)
}

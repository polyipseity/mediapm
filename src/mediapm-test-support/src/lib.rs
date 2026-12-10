//! Dev-only test support for hermetic upstream tests in the mediapm workspace.
//!
//! A test that exercises tool provisioning end to end needs two things a unit
//! test cannot fake: somewhere for the provider layer to fetch from, and bytes
//! for it to provision. [`MockUpstream`] supplies the first — one `wiremock`
//! server standing in for the four upstream hosts behind the provider seams —
//! and [`StubPayloadBuilder`] the second, packing caller-supplied stub bodies
//! into the per-OS containers the pipeline's extractors expect.
//!
//! The crate exists because neither consumer can host this for the other.
//! `mediapm` depends on `mediapm-conductor`, so the dependency cannot run
//! backwards, and a support module inside either crate would be unreachable
//! from the other's test binaries. It is a **dev-dependency** of both and must
//! never become a normal dependency of anything, which is also what keeps
//! `wiremock` out of a shipped binary.
//!
//! # Running a tool
//!
//! [`stub_tool_path`] resolves the `mediapm-stub-tool` binary this crate ships,
//! which stands in for a managed tool a test cannot download. It is located by
//! path rather than through `CARGO_BIN_EXE_*`, which names the current package's
//! binaries alone. Absence is no longer a panic: a consumer's `cargo test-pkg`
//! builds no binary target from this crate, so absence is the normal case there,
//! and [`stub_tool`] compiles the stub from the source it embeds into the running
//! test binary's directory. The panic remains for the runs that can produce no
//! runnable executable at all: a directory that cannot be written, a `rustc` that
//! is missing from `PATH`, and a `rustc` that rejects the source — which is where
//! a candidate failing the behaviour probe ends up in a run with no compiler to
//! replace it.
//!
//! # Seams
//!
//! The provider layer reads its four base URLs from the environment in debug
//! builds (`cfg!(debug_assertions)`); a release build ignores them, so the
//! environment cannot redirect a shipped binary. [`SeamGuard`] installs the
//! values for the duration of a scope and restores whatever was there before.
//!
//! Every guard takes its lock as a **required argument**, so no call site can
//! pick the wrong mutex by omission: `mediapm`'s tests pass
//! `mediapm::example_isolation::env_lock()`, and `mediapm-conductor`'s pass
//! [`env_lock`]. See [`seams`] for why the distinction is load-bearing.
//!
//! # A worked shape
//!
//! ```no_run
//! # async fn example() {
//! use mediapm_test_support::{MockUpstream, PayloadFormat, StubEntry, StubPayloadBuilder};
//!
//! let mock = MockUpstream::start().await;
//! let payload = StubPayloadBuilder::new("yt-dlp")
//!     .slot("linux", "x86_64", "yt-dlp_linux", PayloadFormat::Raw, &[
//!         StubEntry::executable("yt-dlp_linux", b"#!/bin/sh\nexit 0\n".as_slice()),
//!     ])
//!     .build();
//! mock.mount_github_release("yt-dlp", "yt-dlp", "2025.07.15", "c0ffee", &payload.assets()).await;
//!
//! let _seams = mock.all_seams(mediapm_test_support::env_lock());
//! // Every provider URL now resolves to the mock for this scope.
//! # }
//! ```
//!
//! # A whole offline run
//!
//! [`stub_media`] composes the pieces above into the two halves a hermetic run
//! needs: [`stub_media::mount_offline_tool_chain`] writes an executable per
//! managed tool, and [`stub_media::mount_managed_tool_upstreams`] answers the
//! provider seams with those same executables, so a sync provisions them without
//! a network. [`MockMusicBrainz`] answers the tagger's recording and release
//! lookups. [`MockAuthServer`] answers the OAuth and `AcoustID` auth probes and
//! keeps token state local to the test.

pub mod env_registry;
pub mod media_fixture;
pub mod mock_auth;
pub mod mock_musicbrainz;
pub mod mock_upstream;
pub mod normalize;
pub mod picard_contract;
pub mod seams;
pub mod self_binary;
pub mod stub_media;
pub mod stub_payload;
pub mod stub_tool;

pub use media_fixture::{MatroskaFacts, media_fixture_path, read_matroska_facts};
pub use mock_auth::{
    AcoustIdProbeResponse, MockAuthServer, MockEndpointOutcome, RevokeOutcome, SCOPE_STRING,
    TokenExchange,
};
pub use mock_musicbrainz::MockMusicBrainz;
pub use mock_upstream::MockUpstream;
pub use picard_contract::{
    MISSING_PYTHON_MESSAGE, PicardContract, PicardCoverArt, PicardInc, PicardTag,
    run_picard_parity_gate,
};
pub use seams::{
    ALL_SEAMS, GITHUB_API_BASE, GITHUB_DOWNLOAD_BASE, JELLYFIN_BASE, MARTIN_RIEDL_BASE, SeamGuard,
    env_lock, lock_process_env, seam_pairs,
};
pub use self_binary::{SELF_BINARY_DIR_ENV, ensure_self_binary_test_fixtures};
pub use stub_media::{
    CHAIN_TOOLS, INVOCATION_RECORD_ENV, MANIFEST_ENV, ManagedToolUpstreams, OfflineToolChain,
    StubInvocation, mount_managed_tool_upstreams, mount_offline_tool_chain,
};
pub use stub_payload::{
    PayloadFormat, StubAsset, StubEntry, StubPayload, StubPayloadBuilder, host_arch, host_os,
};
pub use stub_tool::{STUB_TOOL_BIN_NAME, stub_tool_path};

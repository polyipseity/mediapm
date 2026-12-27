//! Persistent managed-tool provisioning with CAS-backed materialization.
//!
//! Each tool that declares a `tool_content_map` gets one provisioned entry
//! under `<tools_dir>/<sanitized_tool_id>/`.  An entry contains:
//!
//! - `metadata.json` — version, the full `content_map` (the validity key),
//!   and `last_used_unix_seconds` for TTL-based expiry.
//! - `payload/` — the fully-extracted, ready-to-execute tool content tree.
//! - `lock` — the advisory lock that gates the fast path and the prune sweep,
//!   carrying a header that says what it is. An entry extracted by an older
//!   build carries the same lock under `.lock` instead; that name is never
//!   taken again, and a directory still holding it is reclaimed rather than
//!   kept (see `retain`). A directory that holds it *in use* is the exception:
//!   an older build still locks that name while it runs the payload, so a held
//!   `.lock` is reported and the directory kept.
//!
//! # Single-flight extraction
//!
//! [`ProvisionCache::materialize`] deduplicates concurrent extraction of the
//! same tool: the first caller drives extraction; subsequent callers wait on a
//! [`Notify`](tokio::sync::Notify) and retry the shared-lock fast path after
//! extraction completes.
//!
//! # Lock protocol
//!
//! - **Shared lock** — held by callers that have a valid cache hit.  Multiple
//!   concurrent users of the same tool share the entry via independent fds.
//! - **Exclusive lock** — held by the extraction task while populating or
//!   refreshing an entry.  Prevents concurrent writers.
//!
//! Extraction uses an exclusive lock, then downgrades to shared before
//! returning the [`ProvisionedTool`] RAII guard.  The guard keeps the shared
//! lock alive so the entry cannot be pruned while in use.
//!
//! # Cache lifecycle
//!
//! - **Hit** — `metadata.json` is present, its `content_map` matches, and
//!   `payload/` exists.  The entry's `last_used_unix_seconds` is refreshed.
//! - **Miss** — CAS bytes are fetched concurrently, extracted into a fresh
//!   `payload/` tree, and `metadata.json` is written atomically.
//! - **Expiry** — entries not used within 1 day are pruned by the sweep that a
//!   materialize triggers, at most once per `PRUNE_COOLDOWN_SECONDS` per tools
//!   root. The walk runs on the blocking pool and the triggering materialize
//!   awaits it. An entry left under the pre-rename lock name is reclaimed by the
//!   retain sweep immediately and by this one once its TTL has passed, unless an
//!   older build still holds that lock.

pub(crate) mod extract;
pub(crate) mod helpers;
mod provisioner;
mod retain;
pub(crate) mod types;

pub use helpers::{link_to_sandbox, link_to_sandbox_filtered, sanitize_tool_id};
pub use provisioner::ProvisionCache;
pub use retain::{RetainEvent, retain_only_tool_dirs, retain_only_tool_dirs_with_progress};
pub use types::ProvisionedTool;

/// Per-entry payload directory name (relative to the entry directory).
pub const PAYLOAD_DIR_NAME: &str = "payload";

// Internal constants shared across sub-modules.

/// How long since last use before a provisioned entry is considered expired
/// (24 hours).
///
/// This is the default a [`ProvisionCache`] sweeps with and the value
/// `mediapm.ncl`'s `runtime.lifecycle.provisioned_tool_ttl_seconds` defaults
/// to.
pub const DEFAULT_PROVISION_TTL_SECONDS: u64 = 86_400;

/// Minimum interval between automatic prune sweeps (5 minutes).
pub(crate) const PRUNE_COOLDOWN_SECONDS: u64 = 300;

/// Marker file an older build kept in the tools root to record its last prune.
///
/// This build keeps the cooldown in process memory and only removes the file,
/// so that a tools root upgraded in place loses it (see
/// [`ProvisionCache::materialize`](provisioner::ProvisionCache::materialize)).
pub(crate) const LEGACY_PRUNE_MARKER_FILE_NAME: &str = ".prune-last-used-unix-seconds";

/// Per-entry metadata file name.
pub(crate) const METADATA_FILE_NAME: &str = "metadata.json";

/// Per-entry advisory-lock file name.
///
/// The lock is the file's advisory lock alone; the text beside it is for a
/// person who finds the file and is never parsed.
pub(crate) const LOCK_FILE_NAME: &str = "lock";

/// Per-entry lock name an older build used, kept so a directory that still
/// carries it can be recognized and reclaimed.
pub(crate) const LEGACY_LOCK_FILE_NAME: &str = ".lock";

/// The text an entry writes into its lock file when it creates one.
///
/// It answers the two questions a reader of `<tools_dir>/<id>/lock` has: what
/// the file is, and whether deleting it is safe.
pub(crate) const LOCK_FILE_HEADER: &str = "\
mediapm provision-cache entry lock.
This file is the lock for the tool payload in this directory.
Deleting it while a mediapm process runs is unsafe.
Deleting it while no mediapm process runs forces this tool to be extracted again
and leaves the directory unprunable; remove the whole directory instead.
";

/// On-disk metadata format version.
///
/// Version 2 renames the age field `lastUsedUnixSeconds` to
/// `last_used_unix_seconds`; a directory naming version 1 misses the fast
/// path and is re-extracted.
pub(crate) const VERSION: u32 = 2;

/// Serializes the tests that read or reset the process-wide sweep cooldown.
///
/// The cooldown is process state shared by every tools root, so any test that
/// materializes a payload can consume another test's claim. Under nextest each
/// test is its own process and this costs nothing; under a single-process
/// `cargo test` run it is what keeps the sweep assertions from flaking.
#[cfg(test)]
pub(crate) static SWEEP_STATE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Default maximum number of concurrent extraction tasks.
pub(crate) const DEFAULT_MAX_CONCURRENT: usize = 8;

/// Platform directory names that are never relevant on the current OS.
///
/// A provisioned payload carries every platform's directory, so the linker drops
/// the two that are not the host's. The selection is a `cfg!` rather than four
/// `#[cfg]` definitions because each arm compiles everywhere and only the value
/// differs; an unnamed target keeps the empty list, which is what the previous
/// catch-all arm returned.
pub(crate) const FOREIGN_PLATFORM_DIRS: &[&str] = if cfg!(target_os = "macos") {
    &["linux", "windows"]
} else if cfg!(target_os = "linux") {
    &["macos", "windows"]
} else if cfg!(target_os = "windows") {
    &["linux", "macos"]
} else {
    &[]
};

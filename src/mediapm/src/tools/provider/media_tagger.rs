//! Provider source definitions for `media-tagger`.
//!
//! `media-tagger` is a mediapm self-binary builtin. Its payload is resolved
//! through a generic fallback chain (local sibling, exact-version release URL,
//! debug-only GitHub Actions artifact, optional runtime generation).
//!
//! Canonical version: mediapm build-time git hash (VCS hash kind, fixed at
//! code-writing time).
//!
//! Resolved provenance fields: `resolved_tag` is always `None` — WHY:
//! media-tagger is shipped inside mediapm with no upstream tagged release; its
//! identity is the mediapm build (`resolved_version` = crate version,
//! `resolved_vcs_hash` = mediapm git hash).

use mediapm_conductor::tools::provider::ResolvedToolFetch;

/// Returns the source descriptors for `media-tagger`.
///
/// The mediapm binary is provisioned as a normal CAS payload through the
/// builtin fallback chain.
#[must_use]
pub(crate) fn sources(generator_installed: bool) -> ResolvedToolFetch {
    super::fallback::mediapm_builtin_sources("media-tagger", generator_installed)
}

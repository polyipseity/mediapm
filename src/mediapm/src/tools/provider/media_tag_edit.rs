//! Provider source definitions for `media-tag-edit`.
//!
//! `media-tag-edit` is a mediapm self-binary builtin. Its payload is resolved
//! through a generic fallback chain (local sibling, exact-version release URL,
//! debug-only GitHub Actions artifact, optional runtime generation).
//!
//! The tool keeps a mediapm-build version identity.

use mediapm_conductor::tools::provider::ResolvedToolFetch;

use crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_TOOL_ID;

/// Returns the source descriptors for `media-tag-edit`.
///
/// The mediapm binary is provisioned as a normal CAS payload through the
/// builtin fallback chain.
#[must_use]
pub(crate) fn sources(generator_installed: bool) -> ResolvedToolFetch {
    super::fallback::mediapm_builtin_sources(MEDIA_TAG_EDIT_TOOL_ID, generator_installed)
}

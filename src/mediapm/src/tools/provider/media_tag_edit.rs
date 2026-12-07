//! Provider source definitions for `media-tag-edit`.
//!
//! `media-tag-edit` is a self-binary payload tool: sync provisions the mediapm
//! executable as its payload, so there are no external sources to fetch and
//! [`sources`] is empty.
//!
//! The tool keeps a mediapm-build version identity.

use mediapm_conductor::tools::provider::ResolvedToolFetch;

use crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_BUILTIN_ID;

/// Returns the source descriptors for `media-tag-edit`: none.
///
/// The mediapm binary is provisioned by sync as a self-binary payload, so this
/// tool has no external fetch sources.
#[must_use]
pub(crate) fn sources() -> ResolvedToolFetch {
    ResolvedToolFetch { tool_id: MEDIA_TAG_EDIT_BUILTIN_ID.to_string(), sources: Vec::new() }
}

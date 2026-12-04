//! Provider source definitions for `media-tag-edit`.
//!
//! `media-tag-edit` is a host builtin mediapm runs in-process, so it has no
//! payload to fetch. [`sources`] is empty and the tool keeps a mediapm-build
//! version identity.

use mediapm_conductor::tools::provider::ResolvedToolFetch;

use crate::tools::workflows::media_tag_edit::MEDIA_TAG_EDIT_BUILTIN_ID;

/// Returns the source descriptors for `media-tag-edit`: none.
#[must_use]
pub(crate) fn sources() -> ResolvedToolFetch {
    ResolvedToolFetch { tool_id: MEDIA_TAG_EDIT_BUILTIN_ID.to_string(), sources: Vec::new() }
}

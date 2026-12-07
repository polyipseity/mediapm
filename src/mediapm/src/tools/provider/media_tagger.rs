//! Provider source definitions for `media-tagger`.
//!
//! `media-tagger` is a self-binary payload tool: sync provisions the mediapm
//! executable as its payload, so there are no external sources to fetch and
//! [`sources`] is empty.
//!
//! Canonical version: mediapm build-time git hash (VCS hash kind, fixed at
//! code-writing time).
//!
//! Resolved provenance fields: `resolved_tag` is always `None` — WHY:
//! media-tagger is shipped inside mediapm with no upstream tagged release; its
//! identity is the mediapm build (`resolved_version` = crate version,
//! `resolved_vcs_hash` = mediapm git hash).

use mediapm_conductor::tools::provider::ResolvedToolFetch;

/// Returns the source descriptors for `media-tagger`: none.
///
/// The mediapm binary is provisioned by sync as a self-binary payload, so this
/// tool has no external fetch sources.
#[must_use]
pub(crate) fn sources() -> ResolvedToolFetch {
    ResolvedToolFetch { tool_id: "media-tagger".to_string(), sources: Vec::new() }
}

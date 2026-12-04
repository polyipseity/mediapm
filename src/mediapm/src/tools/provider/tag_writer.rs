//! Provider source definitions for `tag-writer`.
//!
//! `tag-writer` is a host builtin mediapm runs in-process, so it has no
//! payload to fetch. [`sources`] is empty and the tool keeps a mediapm-build
//! version identity.

use mediapm_conductor::tools::provider::ResolvedToolFetch;

/// Returns the source descriptors for `tag-writer`: none.
#[must_use]
pub(crate) fn sources() -> ResolvedToolFetch {
    ResolvedToolFetch { tool_id: "tag-writer".to_string(), sources: Vec::new() }
}

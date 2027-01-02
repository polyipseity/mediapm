//! Provider source definitions for `media-tagger`.
//!
//! `media-tagger` is a mediapm builtin with fallback chain. Its payload is
//! resolved through a generic fallback chain (local sibling, exact-version
//! release URL, debug-only GitHub Actions artifact, optional runtime
//! generation).
//!
//! Canonical version: mediapm build-time git hash (VCS hash kind, fixed at
//! code-writing time).
//!
//! Resolved provenance fields: `resolved_tag` is always `None` — WHY:
//! media-tagger is shipped inside mediapm with no upstream tagged release; its
//! identity is the mediapm build (`resolved_version` = crate version,
//! `resolved_vcs_hash` = mediapm git hash).


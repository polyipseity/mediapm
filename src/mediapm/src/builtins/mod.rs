//! Mediapm builtins: tools that ship inside this binary and are provisioned,
//! keyed, and stamped exactly like an external tool; conductor builtins live in
//! `mediapm-conductor-builtins` and are never mentioned here.
//!
//! `mediapm tool ...` runs these tool pipelines by hand. In workflows the same
//! work runs as ordinary payload tools that execute this binary.

#[cfg(any(feature = "media-tag-edit", feature = "media-tagger"))]
pub mod cli;
#[cfg(feature = "media-tag-edit")]
pub mod media_tag_edit;
#[cfg(feature = "media-tagger")]
pub mod media_tagger;

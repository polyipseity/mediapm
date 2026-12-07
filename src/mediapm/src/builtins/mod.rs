//! Builtin command implementations exposed by the `mediapm` executable.
//!
//! `mediapm builtin ...` runs the tagger/edit pipelines by hand. In workflows
//! the same work runs as ordinary payload tools that execute this binary.

#[cfg(any(feature = "media-tag-edit", feature = "media-tagger"))]
pub mod cli;
#[cfg(feature = "media-tag-edit")]
pub mod media_tag_edit;
#[cfg(feature = "media-tagger")]
pub mod media_tagger;

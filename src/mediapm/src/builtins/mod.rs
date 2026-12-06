//! Builtin command implementations exposed by the `mediapm` executable.
//!
//! `mediapm builtin ...` runs the tagger/edit pipelines by hand. In workflows
//! the same work runs as ordinary payload tools that execute this binary.

pub mod cli;
#[cfg(feature = "media-tag-edit")]
pub mod media_tag_edit;
#[cfg(feature = "media-tagger")]
pub mod media_tagger;

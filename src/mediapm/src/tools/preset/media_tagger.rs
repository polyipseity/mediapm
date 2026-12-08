//! Preset for the `media-tagger` managed tool.

use std::collections::BTreeMap;

use crate::tools::dependency::DependencyTypes;
use crate::tools::workflows;
use crate::tools::workflows::definition::ToolDefinition;

/// Returns the known `DependencyTypes` for each dependency of media-tagger.
#[must_use]
pub(crate) fn dependency_types() -> BTreeMap<&'static str, DependencyTypes> {
    BTreeMap::from([
        ("ffmpeg", DependencyTypes::CROSS_STEP),
        ("media-tag-edit", DependencyTypes::CROSS_STEP),
    ])
}

/// Builds the [`ToolDefinition`] for `media-tagger`.
#[must_use]
pub(crate) fn apply(
    content_map: BTreeMap<String, String>,
    os_exec_paths: &BTreeMap<String, String>,
) -> ToolDefinition {
    workflows::media_tagger::build_media_tagger_spec(content_map, os_exec_paths)
}

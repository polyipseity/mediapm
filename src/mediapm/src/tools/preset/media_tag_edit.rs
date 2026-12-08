//! Preset for the `media-tag-edit` managed tool.

use std::collections::BTreeMap;

use crate::tools::dependency::DependencyTypes;
use crate::tools::workflows;
use crate::tools::workflows::definition::ToolDefinition;

/// A media tool's implementer consumes nothing; it is consumed as a cross-step
/// writer. Declaring an empty map makes it a legal dependency target.
#[must_use]
pub(crate) fn dependency_types() -> BTreeMap<&'static str, DependencyTypes> {
    BTreeMap::new()
}

/// Builds the [`ToolDefinition`] for `media-tag-edit`.
#[must_use]
pub(crate) fn apply(
    content_map: BTreeMap<String, String>,
    os_exec_paths: &BTreeMap<String, String>,
) -> ToolDefinition {
    workflows::media_tag_edit::build_media_tag_edit_spec(content_map, os_exec_paths)
}

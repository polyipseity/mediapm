//! The unified `mediapm.ncl` document model.
//!
//! [`MediaPmDocument`] is the single type every `mediapm.ncl` on disk decodes
//! into, for every schema version: the Nickel ladder in
//! `v1.ncl`–`v19.ncl` migrates a document *up* to the active version first, and
//! only then does this type see it. It therefore carries a version marker and a
//! `runtime` field holding the active `*Latest` boundary value, which is why it
//! lives here rather than in `config/mod.rs`: naming that boundary type is
//! exactly what `config/mod.rs` is forbidden to do.
//!
//! The name itself is unversioned, so callers outside `versions/` may name
//! `MediaPmDocument` freely — through the `pub use` in `config/mod.rs`, which
//! is the crate's usual facade for its config types. What they may not do is
//! reach the boundary value hanging off [`MediaPmDocument::runtime`], which is
//! reached through the unversioned entry points in the parent module.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - This file declares no resolved (`option`-free) type. Everything it
//!   declares is wire-shaped, which is the placement rule the whole
//!   `versions/` directory exists to enforce.
//! - Do not add a `decode`/`migrate_to` mirror of the Nickel ladder here.
//!   Version dispatch is Nickel; two implementations of the same migrations
//!   would drift, and the Nickel one is the one every on-disk document has
//!   actually passed through.
//! - Do not re-export anything from this file. Callers reach
//!   [`MediaPmDocument`] through `super`'s `pub use`, so a second route out
//!   would only widen the boundary.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use mediapm_conductor::PayloadStaging;

use super::v_latest::MediaRuntimeStorageLatest;
use crate::config::{MediaPmState, ToolRequirement, defaults, hierarchy_types, source_types};

/// Top-level mediapm document deserialized from `mediapm.ncl`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaPmDocument {
    /// Schema version marker.
    #[serde(default = "defaults::default_mediapm_document_version")]
    pub version: u32,
    /// Media source entries keyed by unique id.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub media: mediapm_utils::Value::Raw<BTreeMap<String, source_types::MediaSourceSpec>>,
    /// Hierarchy declaration.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub hierarchy: mediapm_utils::Value::Raw<Vec<hierarchy_types::HierarchyNode>>,
    /// Managed tool requirement declarations keyed by tool id.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub tools: mediapm_utils::Value::Raw<BTreeMap<String, ToolRequirement>>,
    /// Runtime configuration overrides.
    #[serde(default, skip_serializing_if = "mediapm_utils::Value::Raw::is_missing")]
    pub runtime: mediapm_utils::Value::Raw<MediaRuntimeStorageLatest>,
    /// Legacy `state` payload accepted for V1 documents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<MediaPmState>,
}

impl Default for MediaPmDocument {
    fn default() -> Self {
        Self {
            version: defaults::MEDIAPM_DOCUMENT_VERSION,
            media: mediapm_utils::Value::Raw::Missing,
            hierarchy: mediapm_utils::Value::Raw::Missing,
            tools: mediapm_utils::Value::Raw::Missing,
            runtime: mediapm_utils::Value::Raw::Missing,
            state: None,
        }
    }
}

impl MediaPmDocument {
    /// Effective media map (empty when omitted).
    #[must_use]
    pub fn media_map(&self) -> &BTreeMap<String, source_types::MediaSourceSpec> {
        static EMPTY: std::sync::OnceLock<BTreeMap<String, source_types::MediaSourceSpec>> =
            std::sync::OnceLock::new();
        self.media.as_stated().unwrap_or_else(|| EMPTY.get_or_init(BTreeMap::new))
    }
    /// Mutable media map, creating an explicit empty map when omitted.
    ///
    /// # Panics
    ///
    /// Panics if the media value is missing after initialization.
    pub fn media_map_mut(&mut self) -> &mut BTreeMap<String, source_types::MediaSourceSpec> {
        if self.media.is_missing() {
            self.media = mediapm_utils::Value::Raw::Stated(BTreeMap::new());
        }
        self.media.as_stated_mut().expect("media stated")
    }
    /// Effective hierarchy list (empty when omitted).
    #[must_use]
    pub fn hierarchy_list(&self) -> &[hierarchy_types::HierarchyNode] {
        self.hierarchy.as_stated().map_or(&[], Vec::as_slice)
    }
    /// Mutable hierarchy list, creating an explicit empty list when omitted.
    ///
    /// # Panics
    ///
    /// Panics if the hierarchy value is missing after initialization.
    pub fn hierarchy_list_mut(&mut self) -> &mut Vec<hierarchy_types::HierarchyNode> {
        if self.hierarchy.is_missing() {
            self.hierarchy = mediapm_utils::Value::Raw::Stated(Vec::new());
        }
        self.hierarchy.as_stated_mut().expect("hierarchy stated")
    }
    /// Effective tools map (empty when omitted).
    #[must_use]
    pub fn tools_map(&self) -> &BTreeMap<String, ToolRequirement> {
        static EMPTY: std::sync::OnceLock<BTreeMap<String, ToolRequirement>> =
            std::sync::OnceLock::new();
        self.tools.as_stated().unwrap_or_else(|| EMPTY.get_or_init(BTreeMap::new))
    }
    /// Mutable tools map, creating an explicit empty map when omitted.
    ///
    /// # Panics
    ///
    /// Panics if the tools value is missing after initialization.
    pub fn tools_map_mut(&mut self) -> &mut BTreeMap<String, ToolRequirement> {
        if self.tools.is_missing() {
            self.tools = mediapm_utils::Value::Raw::Stated(BTreeMap::new());
        }
        self.tools.as_stated_mut().expect("tools stated")
    }
    /// Effective runtime (default when omitted).
    #[must_use]
    pub fn runtime_value(&self) -> MediaRuntimeStorageLatest {
        self.runtime.clone().resolve(MediaRuntimeStorageLatest::default).into_value()
    }
    /// Mutable runtime reference, creating an explicit default when omitted.
    ///
    /// # Panics
    ///
    /// Panics if the runtime value is missing after initialization.
    pub fn runtime_mut(&mut self) -> &mut MediaRuntimeStorageLatest {
        if self.runtime.is_missing() {
            self.runtime = mediapm_utils::Value::Raw::Stated(MediaRuntimeStorageLatest::default());
        }
        self.runtime.as_stated_mut().expect("runtime stated")
    }
}

impl MediaPmDocument {
    /// Trims the user-visible text fields.
    ///
    /// Load calls this before the document reaches the hierarchy, where these
    /// values become metadata substitutions and literal path components: padding
    /// that survived load time would be part of the materialized path.
    ///
    /// A tool entry survives whatever it says. A bare `latest` entry is a request
    /// for that tool at its latest version, which is what `tool add` writes, so
    /// dropping it would silently remove the user's tool.
    pub fn normalize(&mut self) {
        if let Some(media) = self.media.as_stated_mut() {
            for source in media.values_mut() {
                if let Some(value) = source.description.as_stated_mut() {
                    *value = value.trim().to_string();
                }
                if let Some(value) = source.title.as_stated_mut() {
                    *value = value.trim().to_string();
                }
                if let Some(value) = source.artist.as_stated_mut() {
                    *value = value.trim().to_string();
                }
            }
        }
    }

    /// Resolves the staging strategy one tool requirement runs with.
    ///
    /// A tool that names a strategy keeps it; one that says `inherit` takes the
    /// library-wide default from `runtime.conductor.provisioned_tools`.
    #[must_use]
    pub fn effective_payload_staging(&self, tool: &ToolRequirement) -> PayloadStaging {
        let runtime = self.runtime_value();
        let conductor = runtime.conductor_value();
        tool.effective_payload_staging(
            *conductor.provisioned_tools.payload_staging_strategy.value(),
        )
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MediaSourceSpec;

    /// Builds a minimal source whose description, title, and artist carry
    /// surrounding whitespace, so `normalize` has something to trim.
    fn padded_source() -> MediaSourceSpec {
        MediaSourceSpec {
            description: mediapm_utils::Value::Raw::Stated("  a description  ".to_string()),
            title: mediapm_utils::Value::Raw::Stated("\tthe title\n".to_string()),
            artist: mediapm_utils::Value::Raw::Stated("  the artist  ".to_string()),
            ..MediaSourceSpec::default()
        }
    }

    /// Verifies `normalize` trims the user-visible text fields.
    ///
    /// Untrimmed values reach the hierarchy as metadata substitutions and as
    /// literal path components, so whitespace that survives load time becomes
    /// part of the materialized path.
    #[test]
    fn normalize_trims_source_text_fields() {
        let mut document = MediaPmDocument {
            media: mediapm_utils::Value::Raw::Stated(BTreeMap::from([(
                "m1".to_string(),
                padded_source(),
            )])),
            ..MediaPmDocument::default()
        };
        document.normalize();

        let source = &document.media_map()["m1"];
        assert_eq!(source.description_text(), "a description");
        assert_eq!(source.title_text(), "the title");
        assert_eq!(source.artist_text(), "the artist");
    }

    /// Omitted envelope groups stay omitted on serialization (`Raw::Missing`).
    #[test]
    fn omitted_groups_stay_omitted_on_save() {
        let doc = MediaPmDocument::default();
        let json = serde_json::to_value(&doc).expect("serialize");
        let obj = json.as_object().expect("object");
        assert!(!obj.contains_key("media"));
        assert!(!obj.contains_key("hierarchy"));
        assert!(!obj.contains_key("tools"));
        assert!(!obj.contains_key("runtime"));
    }

    /// Explicit empty groups are preserved as stated (not collapsed to omission).
    #[test]
    fn explicit_empty_groups_are_preserved_on_save() {
        let doc = MediaPmDocument {
            media: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            hierarchy: mediapm_utils::Value::Raw::Stated(Vec::new()),
            tools: mediapm_utils::Value::Raw::Stated(BTreeMap::new()),
            runtime: mediapm_utils::Value::Raw::Stated(MediaRuntimeStorageLatest::default()),
            ..MediaPmDocument::default()
        };
        let json = serde_json::to_value(&doc).expect("serialize");
        let obj = json.as_object().expect("object");
        assert!(obj.contains_key("media"));
        assert!(obj.contains_key("hierarchy"));
        assert!(obj.contains_key("tools"));
        assert!(obj.contains_key("runtime"));
    }
}

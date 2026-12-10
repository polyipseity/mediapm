//! Dependency type classification for managed-tool dependencies.
//!
//! [`DependencyTypes`] carries role flags that determine how a dependency is
//! provisioned; a dependency may play one or both roles:
//! - same-step: payload is inlined into the same conductor step (companion).
//! - cross-step: dependency runs as a separate conductor workflow step.
//!
//! The registry function [`known_dependency_type`] provides per-tool lookup.
//! The [`validate_dependency_keys`] function checks all dependency keys for a
//! tool and produces `MPM-E001` errors with "did you mean" suggestions via
//! the [`similar`] crate.

use std::collections::{BTreeMap, BTreeSet};

use mediapm_conductor::tools::provider::ConfigVersionSpec;
use similar::get_close_matches;

use crate::error::MediaPmError;

/// Role flags for a managed-tool dependency; a dependency may play both roles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct DependencyTypes {
    /// Dependency payload is inlined into the same conductor step as the
    /// primary tool (same-step companion).
    same_step: bool,
    /// Dependency runs as a separate conductor workflow step (cross-step).
    cross_step: bool,
}

impl DependencyTypes {
    /// Same-step companion role.
    pub(crate) const SAME_STEP: Self = Self { same_step: true, cross_step: false };
    /// Cross-step tool role.
    pub(crate) const CROSS_STEP: Self = Self { same_step: false, cross_step: true };

    /// Whether the same-step role is set.
    pub(crate) const fn contains_same_step(self) -> bool {
        self.same_step
    }

    /// Whether the cross-step role is set.
    ///
    /// Compiled only under `cfg(test)`: the only callers are this module's
    /// `dependency_types_*` unit tests.
    #[cfg(test)]
    pub(crate) const fn contains_cross_step(self) -> bool {
        self.cross_step
    }

    /// Combine two flag sets (union).
    ///
    /// Compiled only under `cfg(test)`: the only caller is this module's
    /// `dependency_types_combined_contains_both` unit test.
    #[cfg(test)]
    pub(crate) const fn combine(self, other: Self) -> Self {
        Self {
            same_step: self.same_step || other.same_step,
            cross_step: self.cross_step || other.cross_step,
        }
    }
}

/// Looks up the known `DependencyTypes` flags for a dependency of a given tool.
///
/// Returns `None` if the tool or dependency is unknown.
#[must_use]
pub(crate) fn known_dependency_type(tool_id: &str, dep_id: &str) -> Option<DependencyTypes> {
    known_dependency_type_for_tool(tool_id).and_then(|types| types.get(dep_id).copied())
}

/// Returns the full dependency type map for a tool, or `None` if unknown.
#[must_use]
pub(crate) fn known_dependency_type_for_tool(
    tool_id: &str,
) -> Option<BTreeMap<&'static str, DependencyTypes>> {
    match tool_id {
        "yt-dlp" => Some(super::preset::yt_dlp::dependency_types()),
        #[cfg(feature = "media-tagger")]
        "media-tagger" => Some(super::preset::media_tagger::dependency_types()),
        "rsgain" => Some(super::preset::rsgain::dependency_types()),
        #[cfg(feature = "media-tag-edit")]
        "media-tag-edit" => Some(super::preset::media_tag_edit::dependency_types()),
        _ => None,
    }
}

/// Returns the set of `ToolRequirement` field names that actually apply to the
/// given tool.
///
/// Only `ffmpeg` applies the slot fields; all other tools must not set
/// `max_input_slots` / `max_output_slots`. `recheck_seconds` is intentionally
/// absent from every set — it is a global optional field that applies to all
/// tools and is already optional and harmless.
#[must_use]
pub(crate) fn applicable_tool_requirement_fields(tool_id: &str) -> BTreeSet<&'static str> {
    match tool_id {
        "ffmpeg" => BTreeSet::from(["max_input_slots", "max_output_slots"]),
        _ => BTreeSet::new(),
    }
}

/// Find close matches for a dependency key against the given candidates.
///
/// First checks a `_version` suffix heuristic (e.g., `ffmpeg_version` → `ffmpeg`),
/// then falls back to [`similar::get_close_matches`] for general fuzzy matching.
fn find_closest_dep_key(dep_key: &str, valid_keys: &BTreeSet<String>) -> Vec<String> {
    // Always check `_version` suffix stripping as an explicit heuristic.
    // This handles the `ffmpeg_version` → `ffmpeg` case that edit distance
    // would place at the boundary of a 0.6 cutoff.
    if let Some(bare) = dep_key.strip_suffix("_version")
        && valid_keys.contains(bare)
    {
        return vec![bare.to_string()];
    }
    // Fall back to edit-distance-based fuzzy matching via similar crate.
    let candidates: Vec<&str> = valid_keys.iter().map(String::as_str).collect();
    get_close_matches(dep_key, &candidates, 3, 0.6).into_iter().map(ToString::to_string).collect()
}

/// Collect the set of valid dependency key strings for a given tool.
///
/// Valid keys are **exactly** the keys registered via the tool's
/// `dependency_types()`. No union with configured tool IDs — only
/// known dependency types are valid.
fn collect_valid_dep_keys(tool_id: &str) -> BTreeSet<String> {
    let mut valid = BTreeSet::new();
    if let Some(known) = known_dependency_type_for_tool(tool_id) {
        valid.extend(known.into_keys().map(String::from));
    }
    valid
}

/// Validate all dependency keys for a tool. Returns `MPM-E001` on unknown key
/// with "did you mean" suggestion.
///
/// # Errors
///
/// Returns [`MediaPmError::ConfigValidation`] with code `MPM-E001` if any
/// dependency key is not in the valid set.
pub(crate) fn validate_dependency_keys(
    tool_id: &str,
    dependencies: &BTreeMap<String, ConfigVersionSpec>,
) -> Result<(), MediaPmError> {
    // A media tool entry that configures a conductor builtin has no payload and
    // accepts no dependencies. Reject explicitly instead of relying on the
    // accidental "no known dependency types" path.
    if crate::tools::preset::is_known_tool_id(tool_id)
        && let crate::tools::preset::ConductorKind::Builtin(builtin_id) =
            crate::tools::preset::conductor_kind(tool_id)
    {
        let registered = mediapm_conductor::tools::production_builtins()
            .any(|entry| entry.builtin_id == builtin_id);
        if !registered {
            return Err(MediaPmError::ConfigValidation {
                code: "MPM-E001",
                context: format!(
                    "tool \"{tool_id}\" configures the conductor tool \"{builtin_id}\""
                ),
                detail: format!("\"{builtin_id}\" is not a registered conductor builtin"),
                suggestion: "use a registered conductor builtin id".to_string(),
            });
        }
        if !dependencies.is_empty() {
            return Err(MediaPmError::ConfigValidation {
                code: "MPM-E001",
                context: format!(
                    "tool \"{tool_id}\" configures the conductor tool \"{builtin_id}\""
                ),
                detail: format!(
                    "\"{tool_id}\" configures the conductor tool \"{builtin_id}\"; it has no payload and accepts no dependencies"
                ),
                suggestion:
                    "remove the dependencies entry; this conductor builtin is configured but not payload-provisioned"
                        .to_string(),
            });
        }
        return Ok(());
    }

    let valid = collect_valid_dep_keys(tool_id);
    for dep_key in dependencies.keys() {
        if valid.contains(dep_key.as_str()) {
            continue;
        }
        let close = find_closest_dep_key(dep_key, &valid);
        let suggestion = if close.is_empty() {
            if valid.is_empty() {
                format!("tool \"{tool_id}\" does not declare any dependencies")
            } else {
                format!("valid dependency keys for \"{tool_id}\": {}", sorted_join(&valid))
            }
        } else {
            let close_str = close.join("\", \"");
            format!(
                "did you mean \"{close_str}\"? valid dependency keys for \"{tool_id}\": {}",
                sorted_join(&valid)
            )
        };
        return Err(MediaPmError::ConfigValidation {
            code: "MPM-E001",
            context: format!("tool \"{tool_id}\" has undefined dependency \"{dep_key}\""),
            detail: format!("\"{dep_key}\" is not a recognized dependency for \"{tool_id}\""),
            suggestion,
        });
    }
    Ok(())
}

/// Join a set of strings into a human-readable sorted list.
fn sorted_join(set: &BTreeSet<String>) -> String {
    let v: Vec<&str> = set.iter().map(String::as_str).collect();
    v.join(", ")
}

/// The `ToolRequirement` fields whose presence is restricted to specific tools.
///
/// `recheck_seconds` is intentionally excluded — it is a global optional field
/// that applies to every tool. Only the two slot fields are tool-specific.
const RESTRICTED_TOOL_REQUIREMENT_FIELDS: &[&str] = &["max_input_slots", "max_output_slots"];

/// Validate that a tool only sets `ToolRequirement` fields that apply to it.
///
/// Presence is detected from the raw `serde_json::Value` (the `tool_value`
/// already available in the sync loop) because serde fills defaults, so the
/// deserialized `ToolRequirement` cannot distinguish "field absent" from
/// "field set to its default".
///
/// # Errors
///
/// Returns [`MediaPmError::ConfigValidation`] with code `MPM-E001` if a present
/// field is not in [`applicable_tool_requirement_fields`].
pub(crate) fn validate_tool_requirement_fields(
    tool_id: &str,
    tool_value: &serde_json::Value,
) -> Result<(), MediaPmError> {
    let Some(obj) = tool_value.as_object() else {
        return Ok(());
    };
    let applicable = applicable_tool_requirement_fields(tool_id);
    for field in RESTRICTED_TOOL_REQUIREMENT_FIELDS {
        if !obj.contains_key(*field) {
            continue;
        }
        if applicable.contains(*field) {
            continue;
        }
        return Err(MediaPmError::ConfigValidation {
            code: "MPM-E001",
            context: format!("tool \"{tool_id}\" sets unsupported field \"{field}\""),
            detail: format!("\"{field}\" does not apply to \"{tool_id}\""),
            suggestion: "only ffmpeg supports max_input_slots/max_output_slots; remove the field"
                .to_string(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn dependency_types_default_is_none() {
        let flags = DependencyTypes::default();
        assert!(!flags.contains_same_step());
        assert!(!flags.contains_cross_step());
    }

    #[test]
    fn dependency_types_same_step_contains_same_step_only() {
        let flags = DependencyTypes::SAME_STEP;
        assert!(flags.contains_same_step());
        assert!(!flags.contains_cross_step());
    }

    #[test]
    fn dependency_types_cross_step_contains_cross_step_only() {
        let flags = DependencyTypes::CROSS_STEP;
        assert!(!flags.contains_same_step());
        assert!(flags.contains_cross_step());
    }

    #[test]
    fn dependency_types_combined_contains_both() {
        // Both-role semantics: SAME_STEP | CROSS_STEP combination replaces the
        // removed `DependencyType::Both` variant.
        let flags = DependencyTypes::SAME_STEP.combine(DependencyTypes::CROSS_STEP);
        assert!(flags.contains_same_step());
        assert!(flags.contains_cross_step());
    }

    #[test]
    fn known_dependency_type_returns_flags() {
        assert_eq!(known_dependency_type("yt-dlp", "ffmpeg"), Some(DependencyTypes::SAME_STEP));
        assert_eq!(known_dependency_type("rsgain", "sd"), Some(DependencyTypes::CROSS_STEP));
        assert_eq!(known_dependency_type("yt-dlp", "sd"), None);
    }

    // The `media-tagger` arm of `known_dependency_type_for_tool` is behind
    // `feature = "media-tagger"`, so this assertion runs only when the arm is
    // compiled in.
    #[cfg(feature = "media-tagger")]
    #[test]
    fn known_dependency_type_returns_media_tagger_flags() {
        assert_eq!(
            known_dependency_type("media-tagger", "ffmpeg"),
            Some(DependencyTypes::CROSS_STEP)
        );
    }

    #[cfg(feature = "media-tagger")]
    #[test]
    fn regression_media_tagger_declares_media_tag_edit_dependency() {
        let deps = known_dependency_type_for_tool("media-tagger").expect("media-tagger is known");
        assert_eq!(deps.get("ffmpeg"), Some(&DependencyTypes::CROSS_STEP));
        assert_eq!(deps.get("media-tag-edit"), Some(&DependencyTypes::CROSS_STEP));
    }

    #[cfg(feature = "media-tag-edit")]
    #[test]
    fn regression_media_tag_edit_is_a_valid_dependency_target() {
        assert_eq!(known_dependency_type_for_tool("media-tag-edit"), Some(BTreeMap::new()));
    }

    #[test]
    fn validate_unknown_dep_key_error() {
        let mut deps = BTreeMap::new();
        deps.insert("nonexistent_dep".to_string(), ConfigVersionSpec::Latest);
        let result = validate_dependency_keys("yt-dlp", &deps);
        assert!(result.is_err());
        let err = result.unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("yt-dlp"), "error should mention tool");
        assert!(msg.contains("nonexistent_dep"), "error should mention dep key");
        assert!(msg.contains("ffmpeg"), "error should suggest valid deps");
    }

    #[test]
    fn validate_version_suffix_suggests_bare_id() {
        let mut deps = BTreeMap::new();
        deps.insert("ffmpeg_version".to_string(), ConfigVersionSpec::Latest);
        let result = validate_dependency_keys("yt-dlp", &deps);
        assert!(result.is_err());
        let msg = result.unwrap_err().to_string();
        assert!(msg.contains("ffmpeg"), "should suggest correct key");
        assert!(msg.contains("ffmpeg_version"), "should reference used key");
        assert!(msg.contains("did you mean"), "should contain 'did you mean' hint");
    }

    #[test]
    fn validate_known_dep_key_passes() {
        let mut deps = BTreeMap::new();
        deps.insert("ffmpeg".to_string(), ConfigVersionSpec::Latest);
        deps.insert("deno".to_string(), ConfigVersionSpec::Latest);
        let result = validate_dependency_keys("yt-dlp", &deps);
        assert!(result.is_ok(), "known dep keys should pass: {:?}", result.err());
    }

    #[test]
    fn validate_empty_deps_passes() {
        let deps = BTreeMap::new();
        let result = validate_dependency_keys("yt-dlp", &deps);
        assert!(result.is_ok());
    }

    #[test]
    fn validate_close_match_via_similar() {
        // Test the get_close_matches integration with a mild typo.
        let mut deps = BTreeMap::new();
        deps.insert("ffmepg".to_string(), ConfigVersionSpec::Latest);
        let result = validate_dependency_keys("yt-dlp", &deps);
        assert!(result.is_err());
        let msg = result.unwrap_err().to_string();
        assert!(msg.contains("ffmepg"), "should reference used key");
        assert!(msg.contains("did you mean"), "should suggest correct key");
        assert!(msg.contains("ffmpeg"), "suggestion should include ffmpeg");
    }

    #[test]
    fn validate_exactly_no_more() {
        // `sd` is NOT in yt-dlp's dependency_types (it's only in rsgain's).
        // With exact matching, `sd` must be rejected even though `sd` may be
        // configured as a desired tool elsewhere.
        let mut deps = BTreeMap::new();
        deps.insert("sd".to_string(), ConfigVersionSpec::Latest);
        let result = validate_dependency_keys("yt-dlp", &deps);
        assert!(result.is_err(), "sd should NOT be valid for yt-dlp");
        let msg = result.unwrap_err().to_string();
        assert!(msg.contains("MPM-E001"), "should contain error code: {msg}");
        assert!(msg.contains("sd"), "should mention the bad key: {msg}");
        assert!(msg.contains("ffmpeg"), "suggestion should include ffmpeg: {msg}");
        assert!(msg.contains("deno"), "suggestion should include deno: {msg}");
    }

    #[test]
    fn validate_unknown_tool_rejects_all_deps() {
        // Unknown tools have no registered dependency_types, so any dep is rejected.
        let mut deps = BTreeMap::new();
        deps.insert("ffmpeg".to_string(), ConfigVersionSpec::Latest);
        let result = validate_dependency_keys("some-unknown-tool", &deps);
        assert!(result.is_err(), "unknown tool should reject any dep");
        let msg = result.unwrap_err().to_string();
        assert!(msg.contains("MPM-E001"), "should contain error code: {msg}");
        assert!(msg.contains("some-unknown-tool"), "should mention tool: {msg}");
        assert!(
            msg.contains("does not declare any dependencies"),
            "should say tool has no deps: {msg}"
        );
    }

    #[test]
    fn applicable_tool_requirement_fields_ffmpeg_has_slots() {
        let fields = applicable_tool_requirement_fields("ffmpeg");
        assert_eq!(fields.len(), 2, "ffmpeg should apply exactly the slot fields");
        assert!(fields.contains("max_input_slots"));
        assert!(fields.contains("max_output_slots"));
        // recheck_seconds is global-optional and never in any tool's set.
        assert!(!fields.contains("recheck_seconds"));
    }

    #[test]
    fn applicable_tool_requirement_fields_other_empty() {
        for tool in ["yt-dlp", "deno", "rsgain", "sd", "media-tagger", "import"] {
            let fields = applicable_tool_requirement_fields(tool);
            assert!(fields.is_empty(), "{tool} should apply no slot fields");
        }
    }

    /// Slot fields are accepted on ffmpeg — the only tool they apply to.
    ///
    /// The sync-level acceptance run is `sync_accepts_slot_field_on_ffmpeg` in
    /// `tests/int/tool_sync/validation.rs`, which answers ffmpeg's upstream
    /// traffic from a mock. This unit test pins the field-set contract that the
    /// reject direction shares; that direction is covered at the sync level by
    /// `sync_rejects_slot_field_on_non_ffmpeg`, which fires before any network.
    #[test]
    fn slot_fields_are_accepted_on_ffmpeg() {
        let requirement = serde_json::json!({ "max_input_slots": 8, "max_output_slots": 2 });
        validate_tool_requirement_fields("ffmpeg", &requirement)
            .expect("ffmpeg is the tool slot fields apply to");
    }

    #[test]
    fn regression_conductor_tool_without_payload_is_not_a_mediapm_builtin() {
        use crate::tools::preset::conductor_tool_has_no_payload;
        assert!(conductor_tool_has_no_payload("import@v1"));
        assert!(!conductor_tool_has_no_payload("media-tagger"));
        assert!(!conductor_tool_has_no_payload("media-tag-edit"));
    }

    #[test]
    fn regression_builtin_media_tool_rejects_dependencies_explicitly() {
        let mut deps = BTreeMap::new();
        deps.insert("ffmpeg".to_string(), ConfigVersionSpec::Latest);
        let err = validate_dependency_keys("import", &deps).unwrap_err();
        match err {
            MediaPmError::ConfigValidation { code, context, detail, suggestion } => {
                assert_eq!(code, "MPM-E001");
                let msg = format!("{context} {detail} {suggestion}");
                assert!(msg.contains("import"), "{msg}");
                assert!(msg.contains("import@v1"), "{msg}");
                assert!(msg.contains("no payload"), "{msg}");
                assert!(
                    msg.contains("no dependencies") || msg.contains("accepts no dependencies"),
                    "{msg}"
                );
            }
            other => panic!("expected ConfigValidation, got {other:?}"),
        }
    }

    #[test]
    fn regression_builtin_media_tool_accepts_empty_dependencies() {
        validate_dependency_keys("import", &BTreeMap::new()).expect(
            "import is a registered conductor builtin media tool entry with no dependencies",
        );
    }
}

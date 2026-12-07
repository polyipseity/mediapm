//! Report of container-aware tag writes.

/// Describes how a tag write was adapted to the target container.
///
/// The media-tag-edit tool writes this report as a step output so a workflow
/// can see what was joined, repeated, or dropped.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TagEditReport {
    /// Tag names that were written as repeated container fields.
    pub repeated: Vec<String>,
    /// Tag names whose multiple values were joined into one container field.
    pub joined: Vec<String>,
    /// Tag names and reasons for values that could not be written.
    ///
    /// No current write path intentionally drops values; invalid payloads are
    /// rejected before writing. This remains empty unless a backend reports a
    /// lossy skip.
    pub dropped: Vec<(String, String)>,
    /// Matroska elements whose stored CRC-32 did not match contents and was
    /// recomputed during the write. Empty for non-Matroska containers.
    #[serde(default)]
    pub stale_crc_elements: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::TagEditReport;

    /// The report is a step output, so its JSON shape is pinned.
    #[test]
    fn report_json_shape_is_stable() {
        let report = TagEditReport {
            repeated: vec!["ARTIST".to_owned()],
            joined: vec!["GENRE".to_owned()],
            dropped: vec![("COVER".to_owned(), "unsupported".to_owned())],
            stale_crc_elements: vec!["Tags".to_owned()],
        };
        let json = serde_json::to_value(&report).expect("serialize");
        assert_eq!(
            json,
            serde_json::json!({
                "repeated": ["ARTIST"],
                "joined": ["GENRE"],
                "dropped": [["COVER", "unsupported"]],
                "stale_crc_elements": ["Tags"]
            })
        );
    }
}

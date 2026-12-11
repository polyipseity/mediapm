//! Report of container-aware tag writes.

/// Describes how a tag write was adapted to the target container.
///
/// The media-tag-edit tool writes this report as a step output so a workflow
/// can see what was joined, repeated, or dropped.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TagEditReport {
    /// Number of (key, value) tag entries written to the output file.
    ///
    /// Counted where each backend writes its final map: one per value a
    /// container stores as its own entry, and one per entry a backend joins
    /// into a single container field (ID3v2.3 joins with `"; "`). ID3v2.4 is
    /// the exception: it NUL-joins the values into one text frame but still
    /// counts every value. Cover art is written outside the tag map and is not
    /// counted.
    #[serde(default)]
    pub written: usize,
    /// Tag names whose multiple values went into one multi-value tag entry.
    ///
    /// The container decides the shape: ID3v2.4 NUL-joins the values into one
    /// text frame, while Vorbis, MP4, and Matroska store repeated comments,
    /// atoms, or `SimpleTag`s. ID3v2.3 is not listed here because it joins with
    /// `"; "` and is reported in [`Self::joined`] instead.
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
            written: 2,
            repeated: vec!["ARTIST".to_owned()],
            joined: vec!["GENRE".to_owned()],
            dropped: vec![("COVER".to_owned(), "unsupported".to_owned())],
            stale_crc_elements: vec!["Tags".to_owned()],
        };
        let json = serde_json::to_value(&report).expect("serialize");
        assert_eq!(
            json,
            serde_json::json!({
                "written": 2,
                "repeated": ["ARTIST"],
                "joined": ["GENRE"],
                "dropped": [["COVER", "unsupported"]],
                "stale_crc_elements": ["Tags"]
            })
        );
    }

    /// The counts are what a workflow reads from the captured report, so they
    /// must survive the JSON step-output round trip, dropped entries included.
    #[test]
    fn counts_survive_the_captured_report_json_round_trip() {
        let report = TagEditReport {
            written: 3,
            repeated: vec!["ARTIST".to_owned()],
            dropped: vec![("COVER".to_owned(), "unsupported".to_owned())],
            ..TagEditReport::default()
        };
        let captured = serde_json::to_vec_pretty(&report).expect("serialize the captured report");
        let read_back: TagEditReport =
            serde_json::from_slice(&captured).expect("read the captured report");
        let captured = String::from_utf8(captured).expect("the captured report is UTF-8 JSON");
        assert_eq!(read_back.written, 3, "written count survives: {captured}");
        assert_eq!(read_back.repeated, vec!["ARTIST".to_owned()]);
        assert_eq!(read_back.dropped, vec![("COVER".to_owned(), "unsupported".to_owned())]);
    }

    /// A report captured before `written` existed still decodes, as zero.
    #[test]
    fn an_older_captured_report_decodes_with_a_zero_written_count() {
        let read_back: TagEditReport = serde_json::from_str(
            r#"{"repeated":[],"joined":[],"dropped":[],"stale_crc_elements":[]}"#,
        )
        .expect("an older captured report decodes");
        assert_eq!(read_back.written, 0);
    }
}

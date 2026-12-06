/// Stdout progress frame protocol (R45).
///
/// One line per frame: `::mediapm-progress:{json}`.
/// Unrecognised lines must pass through unchanged.
pub const MEDIAPM_PROGRESS_PREFIX: &str = "::mediapm-progress:";

/// Frames a JSON payload as one progress line (no trailing newline).
#[must_use]
pub fn frame_progress_json(json: &str) -> String {
    format!("{MEDIAPM_PROGRESS_PREFIX}{json}")
}

/// Parses a progress frame line, returning the JSON payload.
#[must_use]
pub fn parse_progress_frame(line: &str) -> Option<&str> {
    line.strip_prefix(MEDIAPM_PROGRESS_PREFIX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_json_payload() {
        let json = r#"{"kind":"tick","pct":50}"#;
        let framed = frame_progress_json(json);
        assert_eq!(parse_progress_frame(&framed), Some(json));
    }

    #[test]
    fn ignores_unframed_line() {
        assert_eq!(parse_progress_frame("hello"), None);
    }
}

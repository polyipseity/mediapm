//! Deterministic payload README shared by every payload writer.
//!
//! Every tool payload carries one [`super::PAYLOAD_README_FILE_NAME`] at its
//! root, outside every OS slot. Two producers write it: the downloaded-tool
//! pipeline and the mediapm self-binary release set. Both render it through
//! [`render_payload_readme`], so the table shape and the hashing rule have one
//! source of truth; each row's [`PayloadReadmeProvenance`] selects the
//! provenance sentence, because a recorded version, a URL candidate, and a
//! release layout sibling are not the same kind of source.

/// Where one README row's entry came from.
///
/// A row carries the kind, not just its text, so the column header and the
/// provenance sentence are derived from what the rows actually name. A
/// version header cannot sit over a URL row because no caller supplies a
/// header independently of the rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadReadmeProvenance<'a> {
    /// The sanitized declared URL of a downloaded asset.
    DeclaredSource(&'a str),
    /// The canonical version the sync records for the tool.
    RecordedVersion(&'a str),
    /// The release layout name a self-binary asset was staged from.
    ReleaseLayout(&'a str),
}

impl<'a> PayloadReadmeProvenance<'a> {
    /// The text the provenance cell shows.
    fn value(self) -> &'a str {
        match self {
            Self::DeclaredSource(value)
            | Self::RecordedVersion(value)
            | Self::ReleaseLayout(value) => value,
        }
    }

    /// The column header and the sentence that explains it.
    fn column_and_sentence(self) -> (&'static str, &'static str) {
        match self {
            Self::RecordedVersion(_) => (
                "version",
                "version\ncolumn names the canonical version the sync records for this tool,\n\
                 which is also what `state.json` carries. each hash is the",
            ),
            Self::DeclaredSource(_) => (
                "source",
                "source\ncolumn names each source's first declared candidate, not necessarily the\n\
                 candidate that served it. each hash is the",
            ),
            Self::ReleaseLayout(_) => (
                "source",
                "source\ncolumn names the release layout each asset was staged from. each hash is the",
            ),
        }
    }
}

/// One asset row of the payload README.
///
/// `sha256` is the lowercase hex SHA-256 of the stored payload entry (the
/// content map addresses entries by BLAKE3, so the README records the digest a
/// user can compare against a published release checksum).
/// `provenance` names where the entry came from: the sanitized declared URL of
/// a downloaded asset, the canonical version the sync records for it, or the
/// release layout name of a self-binary asset. None is a timestamp or an
/// absolute path.
#[derive(Debug, Clone, Copy)]
pub struct PayloadReadmeRow<'a> {
    /// Content-map key of the entry, e.g. `linux/` or `windows/mediapm.exe`.
    pub path: &'a str,
    /// Lowercase hex SHA-256 of the stored payload entry.
    pub sha256: &'a str,
    /// Where the entry came from, with the kind that names the column.
    pub provenance: PayloadReadmeProvenance<'a>,
}

/// Escapes one Markdown table cell: `|` cannot start a column, a backslash is
/// escaped so an injected `\|` stays literal, and a line break would end the
/// row entirely.
fn escape_markdown_table_cell(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '|' => escaped.push_str("\\|"),
            '\n' | '\r' => escaped.push(' '),
            other => escaped.push(other),
        }
    }
    escaped
}

/// Renders the deterministic README written at the payload root.
///
/// A pure function of the tool id and the rows: no timestamp, no host path,
/// and no run-specific text, so the same inputs always return the same bytes.
/// The caller owns row order (each writer passes its assets in the order its
/// payload addresses them), which keeps this module free of any platform
/// matrix or payload-layout knowledge. Every row must share one provenance
/// kind; an empty row set names no provenance and renders the source column.
///
/// # Panics
///
/// Panics when the rows mix provenance kinds, which no payload writer
/// produces: one README has one provenance column.
#[must_use]
pub fn render_payload_readme(tool_id: &str, rows: &[PayloadReadmeRow<'_>]) -> String {
    let table = rows
        .iter()
        .map(|row| {
            format!(
                "| {} | {} | {} |",
                escape_markdown_table_cell(row.path),
                row.sha256,
                escape_markdown_table_cell(row.provenance.value())
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let (column, provenance) = match rows.first().map(|row| row.provenance) {
        Some(first) => {
            assert!(
                rows.iter()
                    .all(|row| std::mem::discriminant(&row.provenance)
                        == std::mem::discriminant(&first)),
                "a payload README's rows share one provenance kind"
            );
            first.column_and_sentence()
        }
        None => (
            "source",
            "source\ncolumn names each source's first declared candidate, not necessarily the\n\
             candidate that served it. each hash is the",
        ),
    };
    format!(
        "# mediapm tool payload: {tool_id}\n\n\
         ## assets\n\n\
         | path | sha256 | {column} |\n| --- | --- | --- |\n\
         {table}\n\n\
         ## provenance\n\n\
         provisioned by `mediapm tool sync` from the sources above; a warm sync may\n\
         serve these bytes from the content cache instead of fetching them. the {provenance}\n\
         SHA-256 of the stored payload entry: a `{{os}}/` row is the packed archive mediapm\n\
         materializes, not a file on disk, so this table is not directly consumable by\n\
         `sha256sum -c`. the content map itself addresses entries by BLAKE3.\n\n\
         ## contents\n\n\
         managed by mediapm. editing this file changes the payload content map.\n"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_readme_escapes_table_cells() {
        let rows = [PayloadReadmeRow {
            path: "linux/a|b\nc",
            sha256: "00",
            provenance: PayloadReadmeProvenance::DeclaredSource("https://example.com/a|b"),
        }];
        let readme = render_payload_readme("t", &rows);
        assert!(
            readme.contains("| linux/a\\|b c | 00 | https://example.com/a\\|b |"),
            "pipes and newlines cannot break the table: {readme}"
        );
    }

    #[test]
    fn payload_readme_keeps_the_shared_template() {
        let rows = [PayloadReadmeRow {
            path: "linux/mediapm",
            sha256: "ab",
            provenance: PayloadReadmeProvenance::ReleaseLayout("mediapm-linux-x86_64"),
        }];
        let readme = render_payload_readme("mediapm", &rows);
        assert!(readme.starts_with("# mediapm tool payload: mediapm\n\n## assets\n\n"));
        assert!(readme.ends_with(
            "## contents\n\nmanaged by mediapm. editing this file changes the payload content map.\n"
        ));
    }

    /// The row kind, not a caller-supplied switch, names the column: a
    /// recorded version renders the version header and a declared source the
    /// source one.
    #[test]
    fn payload_readme_names_the_column_from_the_row_provenance() {
        let version = [PayloadReadmeRow {
            path: "linux/ffmpeg",
            sha256: "00",
            provenance: PayloadReadmeProvenance::RecordedVersion("autobuild-1"),
        }];
        let readme = render_payload_readme("ffmpeg", &version);
        assert!(readme.contains("| path | sha256 | version |"), "version header: {readme}");
        assert!(readme.contains("| linux/ffmpeg | 00 | autobuild-1 |"), "version row: {readme}");

        let source = [PayloadReadmeRow {
            path: "linux/ffmpeg",
            sha256: "00",
            provenance: PayloadReadmeProvenance::DeclaredSource("https://example.com/f"),
        }];
        let readme = render_payload_readme("ffmpeg", &source);
        assert!(readme.contains("| path | sha256 | source |"), "source header: {readme}");
        assert!(
            readme.contains("| linux/ffmpeg | 00 | https://example.com/f |"),
            "source row: {readme}"
        );
    }

    /// Rows of one README come from one writer, so a mixed set is a
    /// programming error rather than a table with two meanings per column.
    #[test]
    #[should_panic(expected = "share one provenance kind")]
    fn payload_readme_refuses_mixed_provenance() {
        let rows = [
            PayloadReadmeRow {
                path: "linux/a",
                sha256: "00",
                provenance: PayloadReadmeProvenance::RecordedVersion("v1"),
            },
            PayloadReadmeRow {
                path: "linux/b",
                sha256: "01",
                provenance: PayloadReadmeProvenance::DeclaredSource("https://example.com/b"),
            },
        ];
        let _ = render_payload_readme("t", &rows);
    }
}

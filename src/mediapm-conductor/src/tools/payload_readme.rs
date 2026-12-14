//! Deterministic payload README shared by every payload writer.
//!
//! Every tool payload carries one [`super::PAYLOAD_README_FILE_NAME`] at its
//! root, outside every OS slot. Two producers write it: the downloaded-tool
//! pipeline and the mediapm self-binary release set. Both render it through
//! [`render_payload_readme`], so the table shape and the hashing rule have one
//! source of truth; [`PayloadReadmeProducer`] selects the provenance sentence
//! that differs, because a recorded version, a URL candidate, and a release
//! layout sibling are not the same kind of source.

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
    /// Where the entry came from: a sanitized URL, a canonical version, or a
    /// release layout name.
    pub provenance: &'a str,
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

/// Which payload writer renders the README, selecting the provenance wording.
///
/// The table shape, hashing rule, and tail are shared, but the provenance
/// column means different things: a downloaded asset names a URL candidate or,
/// when the tool's version is already recorded, that version; a self-binary
/// asset names a release layout sibling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadReadmeProducer<'a> {
    /// A tool fetched from upstream sources by the download pipeline.
    ///
    /// `recorded_version` is the canonical version the sync records for the
    /// tool; when given it labels the column `version` and replaces each
    /// row's first declared candidate, which is not necessarily the candidate
    /// that served the bytes.
    Downloaded { recorded_version: Option<&'a str> },
    /// mediapm's own binary, staged from the local release layout.
    SelfBinary,
}

/// Renders the deterministic README written at the payload root.
///
/// A pure function of the tool id, the rows, and the producer: no timestamp,
/// no host path, and no run-specific text, so the same inputs always return
/// the same bytes. The caller owns row order (each writer passes its assets in
/// the order its payload addresses them), which keeps this module free of any
/// platform matrix or payload-layout knowledge.
#[must_use]
pub fn render_payload_readme(
    tool_id: &str,
    rows: &[PayloadReadmeRow<'_>],
    producer: PayloadReadmeProducer<'_>,
) -> String {
    let table = rows
        .iter()
        .map(|row| {
            format!(
                "| {} | {} | {} |",
                escape_markdown_table_cell(row.path),
                row.sha256,
                escape_markdown_table_cell(row.provenance)
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let (column, provenance) = match producer {
        PayloadReadmeProducer::Downloaded { recorded_version: Some(_) } => (
            "version",
            "version\ncolumn names the canonical version the sync records for this tool,\n\
             which is also what `state.json` carries. Each hash is the",
        ),
        PayloadReadmeProducer::Downloaded { recorded_version: None } => (
            "source",
            "source\ncolumn names each source's first declared candidate, not necessarily the\n\
             candidate that served it. Each hash is the",
        ),
        PayloadReadmeProducer::SelfBinary => (
            "source",
            "source\ncolumn names the release layout each asset was staged from. Each hash is the",
        ),
    };
    format!(
        "# mediapm tool payload: {tool_id}\n\n\
         ## Assets\n\n\
         | path | sha256 | {column} |\n| --- | --- | --- |\n\
         {table}\n\n\
         ## Provenance\n\n\
         Provisioned by `mediapm tool sync` from the sources above; a warm sync may\n\
         serve these bytes from the content cache instead of fetching them. The {provenance}\n\
         SHA-256 of the stored payload entry: a `{{os}}/` row is the packed archive mediapm\n\
         materializes, not a file on disk, so this table is not directly consumable by\n\
         `sha256sum -c`. The content map itself addresses entries by BLAKE3.\n\n\
         ## Contents\n\n\
         Managed by mediapm. Editing this file changes the payload content map.\n"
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
            provenance: "https://example.com/a|b",
        }];
        let readme = render_payload_readme(
            "t",
            &rows,
            PayloadReadmeProducer::Downloaded { recorded_version: None },
        );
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
            provenance: "mediapm-linux-x86_64",
        }];
        let readme = render_payload_readme("mediapm", &rows, PayloadReadmeProducer::SelfBinary);
        assert!(readme.starts_with("# mediapm tool payload: mediapm\n\n## Assets\n\n"));
        assert!(readme.ends_with(
            "## Contents\n\nManaged by mediapm. Editing this file changes the payload content map.\n"
        ));
    }
}

//! Nickel config evaluation and rendering utilities.

use std::path::Path;

use nickel_lang_core::eval::cache::CacheImpl;
use nickel_lang_core::program::ProgramBuilder;
use serde_json::Value;

use crate::error::MediaPmError;

/// Evaluates one Nickel source file at `path` to its exported JSON value.
///
/// # Errors
///
/// Returns [`MediaPmError::Workflow`] when the Nickel program cannot be built
/// or evaluated, and [`MediaPmError::ConfigValidation`] (MPM-E004) when the
/// evaluated value cannot be rendered as JSON.
pub fn evaluate_nickel_source_to_json(path: &Path) -> Result<Value, MediaPmError> {
    let mut program = ProgramBuilder::new()
        .add_path(path)
        .build::<CacheImpl>()
        .map_err(|err| MediaPmError::Workflow(format!("failed to create Nickel program: {err}")))?;

    let nickel_value = program.eval_full_for_export().map_err(|err| {
        MediaPmError::Workflow(format!("failed to evaluate '{}': {err:?}", path.display()))
    })?;

    serde_json::to_value(&nickel_value).map_err(|err| MediaPmError::ConfigValidation {
        code: "MPM-E004",
        context: format!("failed to render Nickel value from '{}'", path.display()),
        detail: err.to_string(),
        suggestion: String::new(),
    })
}

/// Parses one floating-point value into `u64` when it is a non-negative
/// integer within representable range.
#[must_use]
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::float_cmp,
    reason = "validating a JSON/Nickel numeric version marker requires exact integer checks and a checked float-to-integer round trip"
)]
pub fn parse_non_negative_integral_u64(value: f64) -> Option<u64> {
    if value.is_sign_negative() || value.is_nan() || value.is_infinite() {
        return None;
    }
    if value.fract() != 0.0 {
        return None;
    }
    let unsigned = value as u64;
    if unsigned as f64 != value {
        return None;
    }
    Some(unsigned)
}

/// Parses one floating-point value into `u32` when it is a non-negative
/// integer within representable range.
#[must_use]
pub fn parse_non_negative_integral_u32(value: f64) -> Option<u32> {
    let raw_u64 = parse_non_negative_integral_u64(value)?;
    u32::try_from(raw_u64).ok()
}

/// Normalizes a Nickel-version-field document-level `version` marker.
///
/// Accepts both integer and floating-point JSON encoded version markers.
#[must_use]
pub fn normalize_version_field_to_u64(value: &serde_json::Value) -> Option<u64> {
    match value {
        serde_json::Value::Number(n) => {
            n.as_u64().or_else(|| n.as_f64().and_then(parse_non_negative_integral_u64))
        }
        _ => None,
    }
}

/// Escapes a path for inclusion in a Nickel double-quoted string literal.
///
/// Nickel normal strings treat `\` as an escape prefix, `"` as the string
/// terminator, and `%{` as interpolation start, so all three must be escaped
/// before embedding an arbitrary filesystem path.
fn nickel_string_escape(raw: &str) -> String {
    raw.replace('\\', "\\\\").replace('"', "\\\"").replace("%{", "\\%{")
}

/// Loads and parses a `mediapm.ncl` file.
///
/// The document is normalized on the way in, so a padded title or description
/// reaches the hierarchy already trimmed: those values become metadata
/// substitutions and literal path components, and whitespace that survived load
/// time would be part of the materialized path. A tool entry that states nothing
/// is dropped here for the same reason it is dropped when a document is encoded:
/// it carries no requirement.
///
/// Documents written against an older supported schema version are migrated
/// through the Nickel `migrate_to` ladder before serde deserialization, so a v4
/// document that records `recheck_seconds = 0` reaches the v5 wire as `"always"`
/// instead of being rejected by the strict v5 deserializer.
///
/// # Errors
///
/// Returns an error when the document cannot be loaded, migrated, or parsed.
pub fn load_mediapm_document(path: &Path) -> Result<crate::config::MediaPmDocument, MediaPmError> {
    #[cfg(test)]
    document_evaluations::record();
    let value = evaluate_nickel_source_to_json(path)?;
    let version = normalize_version_field_to_u64(value.get("version").unwrap_or(&Value::Null));
    let value = if version
        .is_some_and(|v| v < u64::from(crate::config::defaults::MEDIAPM_DOCUMENT_VERSION))
    {
        let abs_path = std::path::absolute(path).map_err(|err| MediaPmError::Io {
            operation: "resolve mediapm document path for migration".to_string(),
            path: path.to_path_buf(),
            source: err,
        })?;
        let escaped = nickel_string_escape(&abs_path.to_string_lossy());
        let target = crate::config::defaults::MEDIAPM_DOCUMENT_VERSION;
        crate::config::versions::evaluate_mod_ncl_expression(&format!(
            "shared.migrate_to {target} (import \"{escaped}\")"
        ))?
    } else {
        value
    };
    let mut document: crate::config::MediaPmDocument =
        serde_json::from_value(value).map_err(|err| MediaPmError::ConfigValidation {
            code: "MPM-E004",
            context: "failed to deserialize mediapm document".to_string(),
            detail: err.to_string(),
            suggestion: String::new(),
        })?;
    document.normalize();
    crate::config::hierarchy_types::validate_hierarchy_templates(document.hierarchy_list())?;
    Ok(document)
}

/// Counts `mediapm.ncl` evaluations on the current thread.
///
/// A regression guard for callers that resolve the same document repeatedly:
/// the sync path used to evaluate it once per phase (and twice per tool in the
/// tool-sync hint), and the only cheap way to hold that down is to assert the
/// count. It is thread-local because lib tests run in parallel, and the sync
/// path it guards is synchronous on the caller's thread.
#[cfg(test)]
pub(crate) mod document_evaluations {
    use std::cell::Cell;

    thread_local! {
        static COUNT: Cell<usize> = const { Cell::new(0) };
    }

    /// Records one evaluation of the document.
    pub(crate) fn record() {
        COUNT.with(|count| count.set(count.get() + 1));
    }

    /// Returns the evaluations recorded since the last call and resets to zero.
    pub(crate) fn take() -> usize {
        COUNT.with(|count| count.replace(0))
    }
}

/// Serializes and writes a `mediapm.ncl` document as proper Nickel source.
///
/// The file is written as Nickel source (not JSON) because it is loaded back
/// via Nickel evaluation — JSON record syntax (`"key": value`) would parse as
/// contract annotations and fail.
///
/// The wire document is saved as-is, preserving field origin: a defaulted
/// (`Raw::Missing`) field stays omitted and an explicit (`Raw::Stated`) field
/// is written even when it equals the current default. Fresh/materialized
/// documents should be explicitized first via
/// [`crate::config::versions::explicit_document`].
///
/// The bytes are published through a sibling temporary and a rename, so a save
/// that cannot finish leaves the previous document where the next sync loads
/// it.
///
/// # Errors
///
/// Returns an error when the document cannot be serialized or written.
pub fn save_mediapm_document(
    path: &Path,
    doc: &crate::config::MediaPmDocument,
) -> Result<(), MediaPmError> {
    let bytes = mediapm_utils::nickel::render_document_as_nickel(doc, "mediapm document")
        .map_err(MediaPmError::Serialization)?;
    mediapm_utils::fs::write_bytes_atomically(path, &bytes).map_err(|err| MediaPmError::Io {
        operation: "write mediapm document".to_string(),
        path: path.to_path_buf(),
        source: err,
    })?;
    Ok(())
}

/// Loads and parses a `state.json` file.
///
/// Tries the JSON path first. If missing, looks for a legacy `state.ncl`
/// (derived by swapping the extension), evaluates it, migrates to JSON,
/// writes the result, and deletes the `.ncl` file. Returns
/// [`crate::config::MediaPmState::default`] when neither exists (first run or reset).
///
/// A document that names a schema version is decoded through that version's
/// reader, and a failure there is reported rather than swallowed: its contents
/// were written to hold data, and reading it as empty would discard that data
/// and let the next scan treat every recorded file as stale. A document that
/// names no version is refused for the same reason: every writer here emits the
/// field first, so a file without one is foreign or damaged, and there is no
/// rung of the ladder whose reader could be trusted with it. The only state a
/// load rebuilds is the one that does not exist.
///
/// # Errors
///
/// Returns [`MediaPmError::Serialization`] when the file cannot be read as JSON
/// or does not match the wire shape of the version it names, and
/// [`MediaPmError::Workflow`] when it names no version, or one this build does
/// not know.
pub fn load_mediapm_state_document(
    path: &Path,
) -> Result<crate::config::MediaPmState, MediaPmError> {
    // 1. Try JSON path.
    if path.exists() {
        let file = std::fs::File::open(path).map_err(|e| MediaPmError::Io {
            operation: "open mediapm state".to_string(),
            path: path.to_path_buf(),
            source: e,
        })?;
        let value: serde_json::Value = serde_json::from_reader(file).map_err(|e| {
            MediaPmError::Serialization(format!(
                "failed to parse mediapm state JSON at '{}': {e}; the file is left in place \
                 because a document that cannot be read may name a version whose contents \
                 would be lost by rebuilding it",
                path.display(),
            ))
        })?;
        if value.get("version").is_none() {
            return Err(MediaPmError::Workflow(format!(
                "mediapm state document at '{}' names no schema version; every writer here emits \
                 one, so the file is either foreign or damaged, and reading it as empty would \
                 discard the files it records",
                path.display(),
            )));
        }
        return crate::state::ser::from_json_value(value);
    }

    // 2. Try legacy Nickel path (.ncl).
    let nickel_path = path.with_extension("ncl");
    if nickel_path.exists() {
        let value = evaluate_nickel_source_to_json(&nickel_path)?;
        let state = crate::state::ser::migrate_from_old_nickel(value)?;

        // Save migrated state as JSON.
        let schema_path = path
            .parent()
            .unwrap_or_else(|| std::path::Path::new("."))
            .join("schemas")
            .join("mediapm")
            .join("mediapm-state")
            .join("v5.schema.json");
        let schema_ref = Some(crate::materializer::outputs::relative_json_ref(path, &schema_path));
        save_mediapm_state_document(path, &state, schema_ref)?;

        // Remove the old .ncl file.
        std::fs::remove_file(&nickel_path).map_err(|e| MediaPmError::Io {
            operation: "remove legacy state.ncl".to_string(),
            path: nickel_path,
            source: e,
        })?;

        return Ok(state);
    }

    // 3. Neither exists — return default.
    Ok(crate::config::MediaPmState::default())
}

/// Serializes and writes a `state.json` document as pretty-printed JSON.
///
/// The document is published by rename, so a save that dies partway leaves the
/// previous document at the path rather than a prefix of the new one. That
/// matters here more than it would for a scratch file: a `state.json` this build
/// cannot parse is an error, not a rebuild, so a torn write would leave a
/// workspace that does not open.
///
/// `state.json` is always written, even when the bytes are unchanged, so a
/// sync pass leaves an audit trail and does not depend on byte-change
/// detection.
///
/// # Errors
///
/// Returns an error when the state cannot be serialized, and an I/O error when
/// the document cannot be published — including the case where its directory is
/// gone, which this path does not create.
pub fn save_mediapm_state_document(
    path: &Path,
    state: &crate::config::MediaPmState,
    schema_ref: Option<String>,
) -> Result<(), MediaPmError> {
    let value = crate::state::ser::to_json_value_with_schema(state, schema_ref)?;
    let json = serde_json::to_string_pretty(&value)
        .map_err(|e| MediaPmError::Serialization(format!("failed to format state JSON: {e}")))?;
    mediapm_utils::fs::write_bytes_atomically(path, json.as_bytes()).map_err(|source| {
        MediaPmError::Io {
            operation: "write mediapm state".to_string(),
            path: path.to_path_buf(),
            source,
        }
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Writes one state document to `state.json` under a fresh artifact root.
    ///
    /// Returns the temp root and the path to the file. The root must outlive the
    /// test body: dropping it removes the document the assertions read back.
    fn state_file_with(
        contents: &[u8],
    ) -> (mediapm_utils::temp::ManagedTempDir, std::path::PathBuf) {
        let root = mediapm_utils::temp::output_dir().expect("artifact dir");
        let path = root.path().join("state.json");
        std::fs::write(&path, contents).expect("write state document");
        (root, path)
    }

    /// Builds a state document holding one recorded file.
    ///
    /// A save of this value writes bytes that differ from any hand-written
    /// fixture, which is what lets a test tell a replacement from an in-place
    /// rewrite.
    fn state_with_one_file() -> crate::config::MediaPmState {
        let mut state = crate::config::MediaPmState::default();
        state.managed_files.insert(
            "media/a.mkv".to_string(),
            crate::config::ManagedFileRecord {
                media_id: "a".to_string(),
                variant: "primary".to_string(),
                hash: "blake3:a".to_string(),
            },
        );
        state
    }

    /// A save replaces the document instead of rewriting it in place.
    ///
    /// A reader that opened `state.json` before a save keeps the document it
    /// opened. An in-place rewrite truncates that same file and writes over it,
    /// so the handle sees the new bytes and, on a crash midway, sees a prefix of
    /// them. A replacement by rename leaves the reader on the old document and
    /// publishes the new one to the next open, which is the guarantee a torn save
    /// needs: the only document that ever exists at the path is a whole one.
    #[test]
    fn a_save_replaces_the_document_instead_of_rewriting_it() {
        let original = b"{\"version\": 5, \"managed_files\": {}, \"managed_tools\": []}";
        let (root, path) = state_file_with(original);
        let mut open_handle =
            std::fs::File::open(&path).expect("open the published document before the save");

        save_mediapm_state_document(&path, &state_with_one_file(), None)
            .expect("save over the document");

        let mut still_open = String::new();
        std::io::Read::read_to_string(&mut open_handle, &mut still_open)
            .expect("read the document the handle opened");
        assert_eq!(
            still_open.as_bytes(),
            original,
            "the handle kept open across the save must still hold the document it opened",
        );

        let published = std::fs::read(&path).expect("read the published document");
        assert!(
            published.windows(11).any(|window| window == b"media/a.mkv"),
            "the new document must be at the path: {}",
            String::from_utf8_lossy(&published),
        );
        let siblings: Vec<String> = std::fs::read_dir(root.path())
            .expect("read the state directory")
            .map(|entry| entry.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            siblings,
            vec!["state.json".to_string()],
            "a save must leave the document and no temporary: {siblings:?}",
        );
    }

    /// A publish that dies after its temporary exists leaves a document the next load reads.
    ///
    /// The user-level guarantee: an interrupted sync leaves a library that still
    /// opens. `state.json` is parsed strictly now — a document this build cannot
    /// read is an error rather than a rebuild — so a save that truncated the
    /// target and stopped would cost the user the recorded files of every media in
    /// the library, not one run.
    ///
    /// The failure is injected at the seam the save uses, on the path the save
    /// uses, and the assertion goes through the real loader rather than through
    /// `std::fs::read`, so this composes the two halves a user depends on.
    #[test]
    fn a_failed_state_publish_leaves_a_document_the_next_load_reads() {
        use std::io::Write as _;

        let (root, path) = state_file_with(b"{}");
        let previous = state_with_one_file();
        save_mediapm_state_document(&path, &previous, None).expect("save the first document");

        let error = mediapm_utils::fs::write_atomically(&path, |file| {
            file.write_all(b"{\"version\": 5, \"managed_fil")?;
            Err(std::io::Error::other("the disk went away"))
        })
        .expect_err("a write that fails must be reported");

        assert_eq!(error.to_string(), "the disk went away", "the writer's error must survive");
        let reloaded =
            load_mediapm_state_document(&path).expect("the previous document must still load");
        assert_eq!(
            reloaded.managed_files, previous.managed_files,
            "the failed publish replaced the recorded files",
        );
        let siblings: Vec<String> = std::fs::read_dir(root.path())
            .expect("read the state directory")
            .map(|entry| entry.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            siblings,
            vec!["state.json".to_string()],
            "the failed publish left a temporary behind: {siblings:?}",
        );
    }

    /// A V4 document loads and is written back as V5, without the field V5 removed.
    ///
    /// The user-level guarantee: a library written by a V4 build keeps every file
    /// and tool it recorded. The deleted per-media workflow map is the one thing
    /// that does not survive, because the conductor's instance records are now its
    /// only home and a second copy could disagree with them.
    #[test]
    fn a_v4_state_document_migrates_to_v5() {
        let document = json!({
            "version": 4,
            "managed_files": {
                "/media/a.mkv": { "media_id": "a", "variant": "primary", "hash": "blake3:a" }
            },
            "managed_tools": [{
                "tool_id": "ffmpeg",
                "version": "7.1",
                "canonical_version": "ffmpeg-v7.1",
                "content_map_hash": "blake3:abc",
                "deployed_at": 1000
            }],
            "workflow_states": {
                "a": { "variant_hashes": { "primary": "blake3:p" }, "steps_completed": 2 }
            }
        });
        let (_root, path) = state_file_with(document.to_string().as_bytes());

        let state = load_mediapm_state_document(&path).expect("a V4 document must load");
        assert_eq!(state.version, 5, "the loader must resolve into the current runtime version");
        assert_eq!(state.managed_files.len(), 1, "the recorded files must survive the migration");
        assert_eq!(state.managed_tools.len(), 1, "the recorded tools must survive the migration");

        save_mediapm_state_document(&path, &state, None).expect("save the migrated state");
        let written: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).expect("read back")).expect("parse back");

        assert_eq!(written["version"], 5, "the ladder is one-way forward");
        assert!(
            written.get("workflow_states").is_none(),
            "V5 has no per-media workflow map, so it must not be written: {written}"
        );
        assert_eq!(
            written["managed_files"]["/media/a.mkv"]["hash"], "blake3:a",
            "the migrated document must still record the file it materialized: {written}"
        );
    }

    /// A state document naming a version this build does not know fails loudly.
    ///
    /// A newer writer must never have its state silently re-read as an older
    /// shape, and the file is left untouched for the build that wrote it.
    #[test]
    fn a_state_document_naming_an_unknown_version_is_an_error() {
        let (_root, path) = state_file_with(json!({ "version": 99 }).to_string().as_bytes());

        let error = load_mediapm_state_document(&path).expect_err("version 99 must not load");
        assert!(
            error.to_string().contains("99"),
            "the diagnostic must name the rejected version: {error}"
        );
        let on_disk = std::fs::read(&path).expect("the file must still be there");
        assert_eq!(
            on_disk,
            json!({ "version": 99 }).to_string().as_bytes(),
            "a rejected document must not be rewritten"
        );
    }

    /// A corrupt body that names a known version reports instead of rebuilding.
    ///
    /// The distinction the guard draws: the document states which ladder rung it
    /// belongs to, so its contents were written to hold data. Reading it as empty
    /// would discard that data and let the next scan treat every recorded file as
    /// stale.
    #[test]
    fn a_corrupt_state_document_naming_a_known_version_is_an_error() {
        let corrupt = json!({ "version": 4, "managed_files": { "a": 1 } });
        let (_root, path) = state_file_with(corrupt.to_string().as_bytes());

        let error =
            load_mediapm_state_document(&path).expect_err("a corrupt V4 body must not rebuild");
        assert!(
            error.to_string().contains("V4"),
            "the diagnostic must name the version it decoded as: {error}"
        );
        let on_disk = std::fs::read(&path).expect("the file must still be there");
        assert_eq!(on_disk, corrupt.to_string().as_bytes(), "a rejected file is never rewritten");
    }

    /// A versionless state document is refused rather than rebuilt.
    ///
    /// Every writer here emits `version` first, so a file without one is foreign
    /// or damaged. Rebuilding it would read the document as empty, discard the
    /// files it records, and let the next scan treat each of them as stale.
    #[test]
    fn a_versionless_state_document_is_an_error() {
        let versionless = json!({ "managed_files": {} });
        let (_root, path) = state_file_with(versionless.to_string().as_bytes());

        let error = load_mediapm_state_document(&path)
            .expect_err("a versionless document must not be read as empty");
        assert!(
            error.to_string().contains("names no schema version"),
            "the diagnostic must say what is missing: {error}"
        );
        let on_disk = std::fs::read(&path).expect("the file must still be there");
        assert_eq!(
            on_disk,
            versionless.to_string().as_bytes(),
            "a refused document is never rewritten"
        );
    }

    /// A state document whose version marker is not a numeric integer is
    /// refused rather than coerced.
    #[test]
    fn a_state_document_with_a_non_numeric_version_marker_is_an_error() {
        let non_numeric = json!({ "version": "5", "managed_files": {} });
        let (_root, path) = state_file_with(non_numeric.to_string().as_bytes());

        let error =
            load_mediapm_state_document(&path).expect_err("a non-numeric marker must not load");
        assert!(
            error.to_string().contains("missing or invalid 'version' field"),
            "the diagnostic must name the invalid marker: {error}"
        );
        let on_disk = std::fs::read(&path).expect("the file must still be there");
        assert_eq!(
            on_disk,
            non_numeric.to_string().as_bytes(),
            "a refused document is never rewritten"
        );
    }

    /// A state document whose version marker exceeds the `u32` range is refused.
    #[test]
    fn a_state_document_with_a_version_marker_beyond_u32_is_an_error() {
        let marker = u64::from(u32::MAX) + 1;
        let beyond = json!({ "version": marker, "managed_files": {} });
        let (_root, path) = state_file_with(beyond.to_string().as_bytes());

        let error =
            load_mediapm_state_document(&path).expect_err("a marker beyond u32 must not load");
        assert!(
            error.to_string().contains("exceeds u32 range"),
            "the diagnostic must name the range refusal: {error}"
        );
        let on_disk = std::fs::read(&path).expect("the file must still be there");
        assert_eq!(on_disk, beyond.to_string().as_bytes(), "a refused document is never rewritten");
    }

    /// A v4 document that recorded `recheck_seconds = 0` loads through the normal
    /// path as `Always`.
    ///
    /// V4 allowed `0`; v5 rejects it. The loader migrates older supported
    /// versions through the Nickel `migrate_to` ladder before serde decode, so
    /// the v4->v5 edge maps the legacy zero to `"always"` rather than surfacing
    /// a rejection to a document that was valid when it was written.
    #[test]
    fn regression_v4_recheck_seconds_zero_loads_as_always() {
        let root = mediapm_utils::temp::output_dir().expect("artifact dir");
        let path = root.path().join("mediapm.ncl");
        std::fs::write(
            &path,
            r#"{
  version = 4,
  tools = {
    "yt-dlp" = { recheck_seconds = 0 },
  },
}
"#,
        )
        .expect("write v4 document");

        let document = load_mediapm_document(&path).expect("v4 document should load");
        assert_eq!(
            document.tools_map()["yt-dlp"].recheck_seconds,
            mediapm_utils::Value::Raw::Stated(crate::config::ToolRecheck::Always),
            "legacy recheck_seconds = 0 must migrate to always"
        );
    }

    /// A v8 document with the old tool id and legacy auth path migrates to the
    /// current version.
    #[test]
    fn v8_tag_writer_and_legacy_auth_path_migrate_to_current_version() {
        let root = mediapm_utils::temp::output_dir().expect("artifact dir");
        let path = root.path().join("mediapm.ncl");
        std::fs::write(
            &path,
            r#"{
  version = 8,
  tools = {
    "tag-writer" = {
      version_spec = "latest",
      dependencies = { "tag-writer" = "latest" },
    },
  },
  runtime = {
    paths = { auth_file = "/state/custom-auth.json" },
  },
}
"#,
        )
        .expect("write v8 document");

        let document = load_mediapm_document(&path).expect("v8 document should migrate");
        assert_eq!(document.version, crate::config::defaults::MEDIAPM_DOCUMENT_VERSION);
        assert!(
            document.tools_map().contains_key("media-tag-edit"),
            "tool key must be renamed: {:?}",
            document.tools_map().keys().collect::<Vec<_>>()
        );
        assert!(
            !document.tools_map().contains_key("tag-writer"),
            "old tool key must be removed: {:?}",
            document.tools_map().keys().collect::<Vec<_>>()
        );
        assert!(
            document.tools_map()["media-tag-edit"]
                .dependencies_map()
                .contains_key("media-tag-edit"),
            "dependency key must be renamed: {:?}",
            document.tools_map()["media-tag-edit"].dependencies_map().keys().collect::<Vec<_>>()
        );

        let runtime = document.runtime_value();
        let resolved = crate::config::versions::resolve_runtime_storage(
            &runtime,
            &crate::config::RuntimeBasePaths {
                workspace_root: "/w".into(),
                mediapm_dir: "/m".into(),
            },
        );
        assert_eq!(
            resolved.auth.file,
            mediapm_utils::Value::Resolved::Explicit(std::path::PathBuf::from(
                "/state/custom-auth.json"
            ))
        );

        let round_trip_path = root.path().join("mediapm-roundtrip.ncl");
        save_mediapm_document(&round_trip_path, &document).expect("save migrated document");
        let round_tripped =
            load_mediapm_document(&round_trip_path).expect("round-tripped document should load");
        assert_eq!(round_tripped.version, crate::config::defaults::MEDIAPM_DOCUMENT_VERSION);
        assert!(round_tripped.tools_map().contains_key("media-tag-edit"));

        let rendered =
            std::fs::read_to_string(&round_trip_path).expect("read round-tripped source");
        assert!(
            !rendered.contains("tag-writer"),
            "round-tripped document must not keep the old tool id:\n{rendered}"
        );
        assert!(
            !rendered.lines().any(|line| line.trim_start().starts_with("auth_file =")),
            "round-tripped document must not keep the legacy auth path:\n{rendered}"
        );
    }

    /// A v8 document that would leave the old tool id in place is diagnosed.
    #[test]
    fn v8_tag_writer_collision_is_diagnosed() {
        let root = mediapm_utils::temp::output_dir().expect("artifact dir");
        let path = root.path().join("mediapm.ncl");
        std::fs::write(
            &path,
            r#"{
  version = 8,
  tools = {
    "tag-writer" = { version_spec = "latest" },
    "media-tag-edit" = { version_spec = "latest" },
  },
}
"#,
        )
        .expect("write v8 document");

        let error = load_mediapm_document(&path).expect_err("collision must be diagnosed");
        let message = error.to_string();
        assert!(
            message.contains("tag-writer") || message.contains("media-tag-edit"),
            "diagnostic must name the colliding tool id: {message}"
        );
    }

    /// A saved explicit default document states every schema value, satisfies the
    /// active contract, and loads back as the default.
    #[test]
    fn save_writes_an_explicit_default_that_validates_and_round_trips() {
        let root = mediapm_utils::temp::output_dir().expect("artifact dir");
        let path = root.path().join("mediapm.ncl");
        let document = crate::config::versions::explicit_document(
            &crate::config::MediaPmDocument::default(),
            root.path(),
        )
        .expect("explicit default");

        save_mediapm_document(&path, &document).expect("save the default document");
        let source = std::fs::read_to_string(&path).expect("read the saved document");

        crate::config::versions::evaluate_mod_ncl_expression(&format!(
            "shared.validate_document ({source})"
        ))
        .expect("the explicit default satisfies the active contract");

        for expected in [
            "mediapm_dir = \".mediapm\"",
            "conductor_step_outputs_dir = \".mediapm/outputs\"",
            "conductor_config_file = \"mediapm.conductor.ncl\"",
            "refresh_expired_login = true",
            "cache_ttl_seconds =",
        ] {
            assert!(source.contains(expected), "expected {expected:?} in:\n{source}");
        }

        let loaded = load_mediapm_document(&path).expect("the explicit default loads back");
        assert_eq!(loaded.version, document.version);
        assert!(loaded.media_map().is_empty());
        assert!(loaded.tools_map().is_empty());
        assert_eq!(
            loaded
                .runtime_value()
                .paths
                .as_stated()
                .and_then(|p| p.mediapm_dir.as_stated())
                .map(String::as_str),
            Some(".mediapm"),
            "the explicit path survives the round trip"
        );
    }

    /// A document that states one value keeps it through save while omitted
    /// fields remain omitted (origin-preserving save).
    #[test]
    fn save_preserves_stated_values_and_omits_unset_fields() {
        let root = mediapm_utils::temp::output_dir().expect("artifact dir");
        let path = root.path().join("mediapm.ncl");
        let mut document = crate::config::MediaPmDocument::default();
        document.runtime_mut().conductor_mut().instance_ttl_seconds =
            mediapm_utils::Value::Resolved::Explicit(17);
        document.runtime_mut().paths_mut().mediapm_dir =
            mediapm_utils::Value::Raw::Stated("custom".to_string());

        save_mediapm_document(&path, &document).expect("save the stated document");
        let loaded = load_mediapm_document(&path).expect("reload");

        let loaded_runtime = loaded.runtime_value();
        assert_eq!(
            loaded_runtime.conductor_value().instance_ttl_seconds,
            mediapm_utils::Value::Resolved::Explicit(17)
        );
        assert_eq!(
            loaded_runtime
                .paths
                .as_stated()
                .and_then(|p| p.mediapm_dir.as_stated())
                .map(String::as_str),
            Some("custom")
        );
        assert!(
            loaded_runtime.paths.as_stated().is_none_or(|p| p.conductor_env_file.is_missing()),
            "an omitted path stays omitted on save (origin preserved)"
        );

        let source = std::fs::read_to_string(&path).expect("read saved source");
        assert!(
            source.contains("mediapm_dir = \"custom\""),
            "explicitly stated path must be written: {source}"
        );
        assert!(
            !source.contains("conductor_env_file"),
            "omitted field must not be written: {source}"
        );
    }

    /// Every sanitization form the contract admits is writable through the
    /// explicit save, validates, and loads back as the same policy.
    #[test]
    fn save_round_trips_every_sanitization_form_the_contract_admits() {
        let root = mediapm_utils::temp::output_dir().expect("artifact dir");
        let policies = [
            crate::config::SanitizePathsConfig::Default,
            crate::config::SanitizePathsConfig::Disabled,
            crate::config::SanitizePathsConfig::Custom(std::collections::BTreeMap::from([
                ('<', '_'),
                (':', '-'),
            ])),
        ];

        for (index, policy) in policies.into_iter().enumerate() {
            let path = root.path().join(format!("mediapm-{index}.ncl"));
            let mut document = crate::config::MediaPmDocument::default();
            document.runtime_mut().mediapm_mut().materialization.sanitize_paths =
                mediapm_utils::Value::Raw::Stated(policy.clone());

            save_mediapm_document(&path, &document).expect("save the stated document");
            let source = std::fs::read_to_string(&path).expect("read the saved document");
            crate::config::versions::evaluate_mod_ncl_expression(&format!(
                "shared.validate_document ({source})"
            ))
            .unwrap_or_else(|err| panic!("{policy:?} must satisfy the active contract: {err}"));

            let loaded = load_mediapm_document(&path).expect("reload");
            assert_eq!(
                loaded.runtime_value().mediapm_value().materialization.sanitize_paths,
                mediapm_utils::Value::Raw::Stated(policy),
                "the policy must survive the explicit save"
            );
        }
    }

    /// A legacy `state.ncl` migration writes the JSON state with a `$schema`
    /// pointing at the schemas layout, not the legacy config layout.
    #[test]
    fn legacy_state_ncl_migration_writes_schemas_path() {
        let root = mediapm_utils::temp::output_dir().expect("artifact dir");
        let json_path = root.path().join("state.json");
        let ncl_path = root.path().join("state.ncl");
        std::fs::write(
            &ncl_path,
            r#"{
  version = 1,
  managed_files = {},
  tool_registry = {},
  active_tools = {},
  workflow_states = {},
}
"#,
        )
        .expect("write legacy state.ncl");

        let loaded = load_mediapm_state_document(&json_path).expect("migrate legacy state");
        assert!(loaded.managed_files.is_empty());
        assert!(!ncl_path.exists(), "legacy state.ncl must be removed after migration");
        assert!(json_path.exists(), "migrated state.json must be written");

        let written: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&json_path).expect("read migrated state"))
                .expect("migrated state is json");
        let schema_ref = written["$schema"].as_str().expect("$schema is a string");
        assert_eq!(schema_ref, "schemas/mediapm/mediapm-state/v5.schema.json");
        assert!(
            !schema_ref.contains("config/mediapm"),
            "schema ref must not use legacy config/mediapm path: {schema_ref}"
        );
    }
}

//! Conductor NCL document loading, saving, and builtin registration.
//!
//! This module manages the two-file conductor document model:
//! - `mediapm.conductor.ncl` — user-owned intent (optional; manual tools,
//!   workflows, and runtime tweaks). Never rewritten by mediapm.
//! - `mediapm.conductor.generated.ncl` — machine-generated tool definitions,
//!   rewritten wholesale on every sync and stamped with the shared
//!   generated-file banner.
//!
//! Mediapm machine state (`state.json`) and conductor runtime state live in
//! mediapm config and the conductor runtime state file respectively, not here.

#[cfg(test)]
use mediapm_conductor::encode_document;
use mediapm_conductor::{
    ConfigSource, NickelDocument, ToolKindSpec, ToolRuntime, ToolSpec, decode_document,
    encode_document_explicit, tools,
};

use crate::conductor_bridge::constants::MEDIAPM_TOOL_ID_PREFIX;
use crate::error::MediaPmError;
use crate::paths::MediaPmPaths;
use crate::tools::workflows::MANAGED_WORKFLOW_PREFIX;

use super::util::write_bytes_if_changed;

/// The conductor documents this workspace loads, under their ranks.
///
/// `mediapm.conductor.ncl` is user-owned intent, so it takes the user footing
/// (rank 0); `mediapm.conductor.generated.ncl` is written by mediapm, so it
/// takes the generated footing (rank 1). A lower rank number is a higher
/// priority, which is what makes a user declaration beat a generated one when
/// the conductor merges them. Both are optional: the user document is absent on
/// most workspaces, and the generated one is absent before the first sync, so a
/// missing file is skipped rather than failing the conductor's load. Callers
/// that need only existing documents filter this list instead of rebuilding it,
/// so no site can pair the two paths with the wrong ranks.
#[must_use]
pub(crate) fn conductor_config_sources(paths: &MediaPmPaths) -> Vec<ConfigSource> {
    vec![
        ConfigSource::user(paths.conductor_user_ncl.clone()).with_optional(true),
        ConfigSource::generated(paths.conductor_generated_ncl.clone()).with_optional(true),
    ]
}

/// Validates that a user-owned conductor document does not collide with the
/// mediapm-managed namespaces (two-file model, condition 2).
///
/// The `mediapm.tools.*` tool namespace and the `mediapm.media.*` workflow
/// namespace are reserved for mediapm's own machine-managed entries. A user
/// document that declares them would be ambiguous once the generated
/// document is merged at load time, so it is rejected with MPM-E009 and the
/// user is told to remove or rename the conflicting entry.
///
/// # Errors
///
/// Returns [`MediaPmError::ConfigValidation`] (MPM-E009) when a tool key or
/// workflow name falls inside a managed namespace.
pub(crate) fn validate_user_doc_namespaces(document: &NickelDocument) -> Result<(), MediaPmError> {
    let managed_tool_prefix = format!("{MEDIAPM_TOOL_ID_PREFIX}.");
    for key in document.tools.value().keys() {
        if key.starts_with(&managed_tool_prefix) {
            return Err(managed_namespace_error("tool key", key, &managed_tool_prefix));
        }
    }
    for workflow in document.workflows.value() {
        if workflow.name.starts_with(MANAGED_WORKFLOW_PREFIX) {
            return Err(managed_namespace_error(
                "workflow name",
                &workflow.name,
                MANAGED_WORKFLOW_PREFIX,
            ));
        }
    }
    Ok(())
}

fn managed_namespace_error(what: &str, name: &str, prefix: &str) -> MediaPmError {
    MediaPmError::ConfigValidation {
        code: "MPM-E009",
        context: "validating user conductor document".to_string(),
        detail: format!("{what} '{name}' uses the reserved managed namespace '{prefix}'"),
        suggestion: "remove or rename the entry; mediapm owns the managed namespace".to_string(),
    }
}

/// Loads the user-owned conductor document (`mediapm.conductor.ncl`), if
/// present, validating that it does not collide with mediapm-managed
/// namespaces.
///
/// Returns `None` when the user document does not exist (the common case —
/// the generated document alone carries conductor state). The user document
/// is never a reconcile save target.
///
/// # Errors
///
/// Returns MPM-E009 when the user document uses a reserved managed
/// namespace, or a document I/O error when loading or decoding fails.
pub(crate) fn load_conductor_user_document(
    paths: &MediaPmPaths,
) -> Result<Option<NickelDocument>, MediaPmError> {
    let path = &paths.conductor_user_ncl;
    if !path.exists() {
        return Ok(None);
    }
    let document = load_conductor_document(path, "conductor user NCL")?;
    validate_user_doc_namespaces(&document)?;
    Ok(Some(document))
}

/// Creates `mediapm.conductor.ncl` when it is missing.
///
/// The user document is intent, not machine state, so its generated default is
/// the truly minimal schema-valid document, `{ version = <latest> }`: every
/// other field has a contract default, so the file states nothing the user did
/// not choose. This is the documented exception to the all-explicit ruling (see
/// [`CONDUCTOR_USER_DOCUMENT_EXPLICIT_EXCEPTIONS`](crate::config::versions::CONDUCTOR_USER_DOCUMENT_EXPLICIT_EXCEPTIONS)).
/// An all-explicit user
/// footing would outrank the generated document in the ranked merge merely
/// because the file exists.
///
/// An existing document is never rewritten.
///
/// # Errors
///
/// Returns a conductor error when the minimal document cannot be rendered,
/// and an I/O error when it cannot be written.
pub(crate) fn ensure_conductor_user_document(paths: &MediaPmPaths) -> Result<(), MediaPmError> {
    if paths.conductor_user_ncl.exists() {
        return Ok(());
    }
    let bytes = mediapm_conductor::config::versions::encode_user_document()?;
    write_bytes_if_changed(&paths.conductor_user_ncl, &bytes, "saving conductor user NCL")
}

/// Loads a conductor NCL document from disk, returning default if missing.
fn load_conductor_document(
    path: &std::path::Path,
    label: &str,
) -> Result<NickelDocument, MediaPmError> {
    if path.exists() {
        let bytes = std::fs::read(path).map_err(|source| MediaPmError::Io {
            operation: format!("reading {label}"),
            path: path.to_path_buf(),
            source,
        })?;
        decode_document(&bytes).map_err(|e| MediaPmError::ConductorDocument {
            operation: format!("decoding {label}"),
            path: path.to_path_buf(),
            detail: e.to_string(),
        })
    } else {
        Ok(NickelDocument::default())
    }
}

/// Encodes and writes a conductor NCL document to disk.
///
/// The user document keeps the ordinary minimal encoding; the generated one
/// goes through [`save_conductor_generated_document`], which states the runtime
/// explicitly. Only tests write a user document from this module.
#[cfg(test)]
fn save_conductor_document(
    path: &std::path::Path,
    document: &NickelDocument,
    label: &str,
) -> Result<(), MediaPmError> {
    let bytes = encode_document(document.clone()).map_err(|e| MediaPmError::ConductorDocument {
        operation: format!("encoding {label}"),
        path: path.to_path_buf(),
        detail: e.to_string(),
    })?;
    write_bytes_if_changed(path, &bytes, &format!("saving {label}"))
}

/// Loads the conductor generated document (`.ncl`) from disk.
///
/// Returns an empty [`NickelDocument`] when the file does not exist, and also
/// when it exists but cannot be decoded. The generated document is machine-owned
/// and rewritten in full from the user document on every sync, so one this build
/// cannot read — a shape an earlier build wrote, or a hand edit — is regenerated
/// rather than allowed to block the sync that would replace it. The warning is
/// loud on purpose: a shape this build still writes would mean an encoder bug,
/// and the only other symptom of that is a document that silently stops being
/// read.
///
/// Discarding the document also discards the tool content maps it carried, so
/// this sync re-resolves and re-fetches the managed tools instead of skipping
/// them. That is the right trade for a document this build could not read at
/// all, and it is why the recovery stays here: the conductor's own
/// `conductor run` loads the same file without an arm and refuses it, because a
/// document that cannot be read is not one it may run.
///
/// A read failure that is not a document-shape failure still fails here, because
/// regenerating would overwrite a file that is merely unreadable right now.
///
/// # Errors
///
/// Returns the I/O error when the file exists and cannot be read.
pub(crate) fn load_conductor_generated_document(
    paths: &MediaPmPaths,
) -> Result<NickelDocument, MediaPmError> {
    let path = &paths.conductor_generated_ncl;
    match load_conductor_document(path, "conductor generated NCL") {
        Err(error @ MediaPmError::ConductorDocument { .. }) => {
            tracing::warn!(
                path = %path.display(),
                error = %error,
                "discarding an unreadable generated conductor document and regenerating it",
            );
            Ok(NickelDocument::default())
        }
        other => other,
    }
}

/// Saves the conductor generated document (`.ncl`) to disk (only if changed).
///
/// The generated document states every conductor-owned runtime setting in full
/// (see [`encode_document_explicit`]): it is machine-owned, so a reader must not
/// have to know this build's defaults to know what the workspace asked for. The
/// user document keeps the ordinary minimal encoding.
pub(crate) fn save_conductor_generated_document(
    paths: &MediaPmPaths,
    document: &mut NickelDocument,
) -> Result<(), MediaPmError> {
    materialize_generated_document(document);
    let bytes = encode_document_explicit(document.clone()).map_err(|e| {
        MediaPmError::ConductorDocument {
            operation: "encoding conductor generated NCL".to_string(),
            path: paths.conductor_generated_ncl.clone(),
            detail: e.to_string(),
        }
    })?;
    write_bytes_if_changed(&paths.conductor_generated_ncl, &bytes, "saving conductor generated NCL")
}

/// Materializes a generated document's top-level fields as explicit.
///
/// The generated document is machine-owned and is encoded with
/// [`encode_document_explicit`], so its top-level fields must be stated even
/// when they still carry the default origin (never mutated, or constructed as
/// defaults). `From<NickelDocument>` drops `Resolved::Default` as missing, so
/// this promotes untouched default top-level fields before encoding. Inner
/// field defaults stay minimal per `encode_document_explicit`.
fn materialize_generated_document(document: &mut NickelDocument) {
    if document.tools.is_default() {
        document.tools = document.tools.clone().materialized();
    }
    if document.workflows.is_default() {
        document.workflows = document.workflows.clone().materialized();
    }
    if document.external_data.is_default() {
        document.external_data = document.external_data.clone().materialized();
    }
    if document.runtime.is_default() {
        document.runtime = document.runtime.clone().materialized();
    }
}

/// Registers missing builtin tool definitions into the generated document.
///
/// Enumerates the registry's production entries
/// ([`mediapm_conductor::tools::production_builtins`]), so a test double the
/// crate exposes for workflow tests cannot reach a user's document.
pub(crate) fn register_missing_builtin_tools(document: &mut NickelDocument) {
    for builtin in tools::production_builtins() {
        if !document.tools.value().contains_key(builtin.builtin_id) {
            // Builtin input/default-input contracts are owned by the registry;
            // v7 forbids restating them on builtin tool specs.
            document.tools.value_mut().insert(
                builtin.builtin_id.to_string(),
                ToolSpec {
                    version: mediapm_utils::Value::Resolved::Default(None),
                    name: builtin.name.to_string(),
                    kind: ToolKindSpec::Builtin { builtin_id: builtin.builtin_id.to_string() },
                    inputs: mediapm_utils::Value::Resolved::Default(
                        std::collections::BTreeMap::new(),
                    ),
                    default_inputs: mediapm_utils::Value::Resolved::Default(
                        std::collections::BTreeMap::new(),
                    ),
                    outputs: mediapm_utils::Value::Resolved::Default(
                        std::collections::BTreeMap::new(),
                    ),
                    runtime: mediapm_utils::Value::Resolved::Default(ToolRuntime::default()),
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use mediapm_conductor::WorkflowSpec;

    use super::*;

    fn doc_with_tool_keys(keys: &[&str]) -> NickelDocument {
        let tools = keys
            .iter()
            .map(|key| {
                (
                    (*key).to_string(),
                    ToolSpec {
                        version: mediapm_utils::Value::Resolved::Default(None),
                        name: key.split('@').next().unwrap_or(key).to_string(),
                        kind: ToolKindSpec::default(),
                        ..Default::default()
                    },
                )
            })
            .collect();
        NickelDocument {
            tools: mediapm_utils::Value::Resolved::Explicit(tools),
            ..Default::default()
        }
    }

    fn doc_with_workflow_names(names: &[&str]) -> NickelDocument {
        NickelDocument {
            workflows: mediapm_utils::Value::Resolved::Explicit(
                names
                    .iter()
                    .map(|name| WorkflowSpec {
                        name: (*name).to_string(),
                        display_name: mediapm_utils::Value::Resolved::Explicit(None),
                        description: mediapm_utils::Value::Resolved::Default(None),
                        steps: mediapm_utils::Value::Resolved::Explicit(vec![]),
                    })
                    .collect(),
            ),
            ..Default::default()
        }
    }

    #[test]
    fn validate_user_doc_namespaces_accepts_clean_doc() {
        let doc = doc_with_tool_keys(&["user_script", "my-tool@v1"]);
        assert!(validate_user_doc_namespaces(&doc).is_ok());
        let doc = doc_with_workflow_names(&["transcode", "archive.manual"]);
        assert!(validate_user_doc_namespaces(&doc).is_ok());
    }

    #[test]
    fn validate_user_doc_namespaces_rejects_managed_tool_key() {
        let doc = doc_with_tool_keys(&["mediapm.tools.ffmpeg@blake3:abc"]);
        let err =
            validate_user_doc_namespaces(&doc).expect_err("managed tool key must be rejected");
        assert_eq!(err.code(), "MPM-E009");
        let msg = err.to_string();
        assert!(msg.contains("mediapm.tools."), "error must name the reserved prefix: {msg}");
    }

    #[test]
    fn validate_user_doc_namespaces_rejects_managed_workflow_name() {
        let doc = doc_with_workflow_names(&["mediapm.media.youtube"]);
        let err =
            validate_user_doc_namespaces(&doc).expect_err("managed workflow name must be rejected");
        assert_eq!(err.code(), "MPM-E009");
    }

    #[test]
    fn validate_user_doc_namespaces_accepts_non_managed_prefix_lookalikes() {
        // `mediapm.tools-extra` and `mediapm.media-extra` share the prefix
        // characters but fall outside the managed namespace (which is the
        // dotted `mediapm.tools.` / `mediapm.media.` form).
        let doc = doc_with_tool_keys(&["mediapm.tools-extra"]);
        assert!(validate_user_doc_namespaces(&doc).is_ok());
        let doc = doc_with_workflow_names(&["mediapm.media-extra"]);
        assert!(validate_user_doc_namespaces(&doc).is_ok());
    }

    #[test]
    fn load_conductor_user_document_returns_none_when_missing() {
        let tmp = mediapm_utils::temp::output_dir().unwrap();
        let paths = MediaPmPaths::from_root(tmp.path());
        let loaded = load_conductor_user_document(&paths).expect("missing user doc loads as None");
        assert!(loaded.is_none());
    }

    /// The workspace's conductor documents carry the user and generated
    /// footings, so a user declaration outranks a generated one in the merge.
    #[test]
    fn conductor_config_sources_rank_user_before_generated() {
        let tmp = mediapm_utils::temp::output_dir().unwrap();
        let paths = MediaPmPaths::from_root(tmp.path());

        let sources = conductor_config_sources(&paths);
        assert_eq!(sources.len(), 2);
        assert_eq!(sources[0].path(), paths.conductor_user_ncl.as_path());
        assert_eq!(sources[0].origin(), mediapm_conductor::ConfigOrigin::User);
        assert!(sources[0].is_optional(), "the user document may be absent");
        assert_eq!(sources[1].path(), paths.conductor_generated_ncl.as_path());
        assert_eq!(sources[1].origin(), mediapm_conductor::ConfigOrigin::Generated);
        assert!(sources[1].is_optional(), "the generated document may be absent before sync");
        assert!(
            sources[0].rank() < sources[1].rank(),
            "the user footing must be the higher priority"
        );
    }

    #[test]
    fn load_conductor_user_document_loads_and_validates() {
        let tmp = mediapm_utils::temp::output_dir().unwrap();
        let paths = MediaPmPaths::from_root(tmp.path());

        // A clean user doc round-trips through load + validate.
        let doc = doc_with_tool_keys(&["user_script"]);
        save_conductor_document(&paths.conductor_user_ncl, &doc, "test user NCL")
            .expect("save user doc");
        let loaded =
            load_conductor_user_document(&paths).expect("clean user doc loads").expect("some doc");
        assert_eq!(loaded.tools.value().len(), 1);

        // A doc with a managed-namespace entry fails validation with MPM-E009.
        let bad = doc_with_tool_keys(&["mediapm.tools.yt-dlp"]);
        save_conductor_document(&paths.conductor_user_ncl, &bad, "test user NCL")
            .expect("save bad user doc");
        let err = load_conductor_user_document(&paths).expect_err("managed namespace must fail");
        assert_eq!(err.code(), "MPM-E009");
    }

    /// A declared tool version survives the writer, and an undeclared one stays
    /// undeclared rather than becoming an empty string.
    ///
    /// The writer is the only path that persists the generated document, so a
    /// version dropped here would leave every production workflow row without
    /// one no matter what the merge produced.
    #[test]
    fn generated_document_round_trips_declared_tool_version() {
        let tmp = mediapm_utils::temp::output_dir().unwrap();
        let paths = MediaPmPaths::from_root(tmp.path());

        let mut doc = NickelDocument {
            tools: mediapm_utils::Value::Resolved::Explicit(BTreeMap::from([
                (
                    "mediapm.tools.yt-dlp@somehash".to_string(),
                    ToolSpec {
                        version: mediapm_utils::Value::Resolved::Explicit(Some("v7.1".to_string())),
                        name: "mediapm.tools.yt-dlp@somehash".to_string(),
                        kind: ToolKindSpec::default(),
                        ..Default::default()
                    },
                ),
                ("echo".to_string(), ToolSpec { name: "echo".to_string(), ..Default::default() }),
            ])),
            ..Default::default()
        };

        save_conductor_generated_document(&paths, &mut doc).expect("save generated doc");
        let loaded = load_conductor_generated_document(&paths).expect("load generated doc");

        assert_eq!(
            loaded.tools.value()["mediapm.tools.yt-dlp@somehash"].version.value().as_deref(),
            Some("v7.1")
        );
        assert_eq!(loaded.tools.value()["echo"].version.value().as_deref(), None);
    }

    /// A missing user document is generated as the truly minimal schema-valid
    /// document, and an existing one is never rewritten.
    #[test]
    fn ensure_conductor_user_document_writes_a_minimal_schema_valid_default_once() {
        let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
        let paths = MediaPmPaths::from_root(tmp.path());
        assert!(!paths.conductor_user_ncl.exists(), "fresh root has no user document");

        ensure_conductor_user_document(&paths).expect("generate the user document");
        let first = std::fs::read(&paths.conductor_user_ncl).expect("read generated document");
        let first_text = String::from_utf8(first.clone()).expect("the user document is UTF-8");
        assert_eq!(
            first_text.lines().next(),
            Some("{"),
            "the user document opens with the Nickel record, not a banner"
        );
        assert!(
            !first_text.contains("GENERATED"),
            "a user-owned document must carry no generated-file banner: {first_text}"
        );
        let evaluated =
            crate::config::nickel_io::evaluate_nickel_source_to_json(&paths.conductor_user_ncl)
                .expect("the generated document evaluates");
        assert_eq!(
            evaluated,
            serde_json::json!({ "version": mediapm_conductor::config::versions::latest_version() }),
            "the generated user document states only the required version"
        );
        let decoded = decode_document(&first).expect("the generated document decodes");
        assert_eq!(
            serde_json::to_value(&decoded).expect("decoded to JSON"),
            serde_json::to_value(NickelDocument::default()).expect("default to JSON"),
            "the generated user document is the minimal schema-valid default"
        );

        ensure_conductor_user_document(&paths).expect("second ensure is a no-op");
        assert_eq!(
            std::fs::read(&paths.conductor_user_ncl).expect("read again"),
            first,
            "an existing user document must never be rewritten"
        );
    }

    /// The generated user document states nothing, so it cannot outrank the
    /// generated document for a value the user never chose.
    #[test]
    fn minimal_user_document_does_not_beat_a_generated_platform_list() {
        use mediapm_conductor::config::{
            ConductorRuntimeConfig, PlatformInheritedEnvVars, RuntimeConductorConfig,
            RuntimePlatformEnvConfig,
        };

        let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
        let paths = MediaPmPaths::from_root(tmp.path());
        ensure_conductor_user_document(&paths).expect("generate the user document");

        let generated_platforms = PlatformInheritedEnvVars {
            windows: mediapm_utils::Value::Resolved::Explicit(vec![
                "GENERATED_WINDOWS".to_string(),
            ]),
            linux: mediapm_utils::Value::Resolved::Explicit(vec![
                "GENERATED_LINUX".to_string(),
            ]),
            macos: mediapm_utils::Value::Resolved::Explicit(vec![
                "GENERATED_MACOS".to_string(),
            ]),
        };
        let mut generated = NickelDocument {
            runtime: mediapm_utils::Value::Resolved::Explicit(ConductorRuntimeConfig {
                conductor: RuntimeConductorConfig {
                    environment: RuntimePlatformEnvConfig {
                        platform_inherited_env_vars: mediapm_utils::Value::Resolved::Explicit(
                            generated_platforms.clone(),
                        ),
                    },
                    ..Default::default()
                },
                ..Default::default()
            }),
            ..Default::default()
        };
        save_conductor_generated_document(&paths, &mut generated)
            .expect("save the generated document");

        let merged = mediapm_conductor::merge_document_sources(&conductor_config_sources(&paths))
            .expect("the user and generated documents merge");
        assert_eq!(
            *merged.runtime.value().conductor.environment.platform_inherited_env_vars.value(),
            generated_platforms,
            "the minimal user document must not shadow the generated platform list"
        );
    }

    /// Every conductor document type has an exception list whose entries carry
    /// a justification, and the user document's documented exception is the
    /// whole-document minimal encoding.
    #[test]
    fn conductor_document_exception_lists_are_documented() {
        use crate::config::versions::{
            CONDUCTOR_GENERATED_DOCUMENT_EXPLICIT_EXCEPTIONS,
            CONDUCTOR_USER_DOCUMENT_EXPLICIT_EXCEPTIONS,
        };

        assert_eq!(
            CONDUCTOR_USER_DOCUMENT_EXPLICIT_EXCEPTIONS
                .iter()
                .map(|exception| exception.field)
                .collect::<Vec<_>>(),
            vec!["*"],
            "the user document is the documented whole-document exception"
        );
        assert_eq!(
            CONDUCTOR_GENERATED_DOCUMENT_EXPLICIT_EXCEPTIONS
                .iter()
                .map(|exception| exception.field)
                .collect::<Vec<_>>(),
            vec!["tools.*", "external_data"]
        );

        for exception in CONDUCTOR_USER_DOCUMENT_EXPLICIT_EXCEPTIONS
            .iter()
            .chain(CONDUCTOR_GENERATED_DOCUMENT_EXPLICIT_EXCEPTIONS)
        {
            assert!(
                !exception.reason.trim().is_empty(),
                "exception '{}' needs an owner justification",
                exception.field
            );
        }
    }
}

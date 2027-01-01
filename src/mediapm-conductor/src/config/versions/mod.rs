//! Versioned persistence for Nickel configuration envelopes.
//!
//! ## Policy
//!
//! - Historical schema migration uses Nickel files (`v<N>.ncl`), not Rust.
//! - This module bridges between persisted wire formats and runtime config
//!   types. Do not import unversioned config types directly from version modules.
//! - The latest bridge is in `v_latest.rs`.
//!
//! ## DO NOT REMOVE: versions policy guard
//!
//! - Version dispatch is Nickel: `mod.ncl` owns `current_version`,
//!   `supported_versions`, and `migrate_to`, and each `vN.ncl` owns the
//!   migration into itself. Do not re-introduce a parallel Rust dispatcher
//!   over the same versions.
//! - `v_latest.rs` owns the active `*Latest` boundary family. This module is
//!   the ONLY bridge between that family and the resolved (option-free) types
//!   in `config/mod.rs`: `from_boundary` (read direction), `into_boundary`
//!   (encode direction), and `merge_document_sources` (multi-document load +
//!   merge) all live here. `config/mod.rs` names no version path at all.
//! - This module MAY import from `v_latest`, but MUST NOT re-export any
//!   versioned symbol outside `versions/`. A re-export would let an outside
//!   caller name a `*Latest` type, which is the leak these entry points exist
//!   to close.
//! - `resolve_version_contract` is the registry: a version this build cannot
//!   name a contract file for must be an error, never a fallback to the
//!   newest contract.

pub(crate) mod v_latest;

mod merge;

use std::path::Path;

use crate::config::source::ConfigSource;
use crate::error::ConductorError;

use super::nickel_io::{evaluate_document_source, migrate_document_source_to_version};

/// Source of the v1 Nickel contract (needed for backward migration validation).
pub(crate) const V1_NCL_SOURCE: &str = include_str!("v1.ncl");
/// Source of the v2 Nickel contract (needed for migration down from v3).
pub(crate) const V2_NCL_SOURCE: &str = include_str!("v2.ncl");
/// Source of the v3 Nickel contract (needed for migration down from v4).
pub(crate) const V3_NCL_SOURCE: &str = include_str!("v3.ncl");
/// Source of the v4 Nickel contract (needed for migration down from v5).
pub(crate) const V4_NCL_SOURCE: &str = include_str!("v4.ncl");
/// Source of the v5 Nickel contract (needed for migration down from v6).
pub(crate) const V5_NCL_SOURCE: &str = include_str!("v5.ncl");
/// Source of the v6 Nickel contract.
pub(crate) const V6_NCL_SOURCE: &str = include_str!("v6.ncl");
/// Source of the v7 Nickel contract.
pub(crate) const V7_NCL_SOURCE: &str = include_str!("v7.ncl");
/// Source of the v8 Nickel contract.
pub(crate) const V8_NCL_SOURCE: &str = include_str!("v8.ncl");
/// Source of the v9 Nickel contract.
pub(crate) const V9_NCL_SOURCE: &str = include_str!("v9.ncl");
/// Source of the v10 Nickel contract.
pub(crate) const V10_NCL_SOURCE: &str = include_str!("v10.ncl");
/// Source of the v11 Nickel contract.
pub(crate) const V11_NCL_SOURCE: &str = include_str!("v11.ncl");
/// Source of the v12 Nickel contract.
pub(crate) const V12_NCL_SOURCE: &str = include_str!("v12.ncl");
/// Source of the v13 Nickel contract.
pub(crate) const V13_NCL_SOURCE: &str = include_str!("v13.ncl");
/// Source of the v14 Nickel contract.
pub(crate) const V14_NCL_SOURCE: &str = include_str!("v14.ncl");
/// Source of the v15 Nickel contract.
pub(crate) const V15_NCL_SOURCE: &str = include_str!("v15.ncl");

/// Source of the v16 Nickel contract.
pub(crate) const V16_NCL_SOURCE: &str = include_str!("v16.ncl");

/// Source of the v17 Nickel contract.
pub(crate) const V17_NCL_SOURCE: &str = include_str!("v17.ncl");

/// Fixed embedded migration helper module.
pub(crate) const MOD_NCL_SOURCE: &str = include_str!("mod.ncl");

/// Every contract source this build evaluates, under the relative path used by
/// scratch evaluation and schema export.
///
/// A reader of an exported contract directory sees exactly the sources the
/// runtime validates a document against, so no hand-maintained schema can
/// describe a rule the process does not enforce. The list is the source of
/// truth for that export: a version added below reaches it without a second
/// edit, and `SUPPORTED_VERSIONS` stays the single statement of which versions
/// exist.
#[must_use]
pub fn contract_sources() -> &'static [(&'static str, &'static str)] {
    &[
        ("config/mod.ncl", MOD_NCL_SOURCE),
        ("config/v1.ncl", V1_NCL_SOURCE),
        ("config/v2.ncl", V2_NCL_SOURCE),
        ("config/v3.ncl", V3_NCL_SOURCE),
        ("config/v4.ncl", V4_NCL_SOURCE),
        ("config/v5.ncl", V5_NCL_SOURCE),
        ("config/v6.ncl", V6_NCL_SOURCE),
        ("config/v7.ncl", V7_NCL_SOURCE),
        ("config/v8.ncl", V8_NCL_SOURCE),
        ("config/v9.ncl", V9_NCL_SOURCE),
        ("config/v10.ncl", V10_NCL_SOURCE),
        ("config/v11.ncl", V11_NCL_SOURCE),
        ("config/v12.ncl", V12_NCL_SOURCE),
        ("config/v13.ncl", V13_NCL_SOURCE),
        ("config/v14.ncl", V14_NCL_SOURCE),
        ("config/v15.ncl", V15_NCL_SOURCE),
        ("config/v16.ncl", V16_NCL_SOURCE),
        ("config/v17.ncl", V17_NCL_SOURCE),
    ]
}

/// Every schema version this build reads, in order.
///
/// The contract resolution below and the diagnostic it reports on an unknown
/// version both read this list, so a version added to the arms alone cannot
/// reach a document while staying out of the message that says which versions
/// exist.
pub(crate) const SUPPORTED_VERSIONS: &[u32] =
    &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17];

/// Resolves one requested schema marker to the embedded Nickel contract file
/// relative path within the scratch/export layout.
pub(super) fn resolve_version_contract(
    requested_version: u32,
    document_kind: &str,
) -> Result<&'static str, ConductorError> {
    match requested_version {
        1 => Ok("config/v1.ncl"),
        2 => Ok("config/v2.ncl"),
        3 => Ok("config/v3.ncl"),
        4 => Ok("config/v4.ncl"),
        5 => Ok("config/v5.ncl"),
        6 => Ok("config/v6.ncl"),
        7 => Ok("config/v7.ncl"),
        8 => Ok("config/v8.ncl"),
        9 => Ok("config/v9.ncl"),
        10 => Ok("config/v10.ncl"),
        11 => Ok("config/v11.ncl"),
        12 => Ok("config/v12.ncl"),
        13 => Ok("config/v13.ncl"),
        14 => Ok("config/v14.ncl"),
        15 => Ok("config/v15.ncl"),
        16 => Ok("config/v16.ncl"),
        17 => Ok("config/v17.ncl"),
        _ => {
            let supported = SUPPORTED_VERSIONS.iter().map(u32::to_string).collect::<Vec<_>>();
            Err(ConductorError::Workflow(format!(
                "unsupported {document_kind} schema version {requested_version}; expected one of {}",
                supported.join(", ")
            )))
        }
    }
}

// ---------------------------------------------------------------------------
// Boundary entry points
//
// These are the ONLY way to cross between the `*Latest` wire family and the
// resolved runtime types. None of them names a `*Latest` type in its
// signature, so a caller outside `versions/` cannot construct one to pass in.
// ---------------------------------------------------------------------------

/// Resolves a raw Nickel document source into the runtime config document.
///
/// This is the read-direction boundary entry point: it parses (evaluating the
/// source through the versioned migration pipeline) and then resolves boundary
/// defaults in one step, so the caller never handles a `*Latest` value. The
/// `content_map` subset `external_data` invariant is enforced before the
/// resolved document is returned.
///
/// # Errors
///
/// Returns [`ConductorError::Serialization`] when the source is not valid
/// UTF-8 or Nickel evaluation/migration fails, and
/// [`ConductorError::Workflow`] when the resolved document violates the
/// `content_map` subset `external_data` invariant or the payload-staging
/// invariant.
///
/// A `builtin` spec may name any id: the document layer has no registry to
/// judge one against, and a host program legitimately names ids this build
/// cannot know. Whether a run can dispatch an id is answered when the run
/// starts, against this build's builtins plus the host's runners.
pub(crate) fn from_boundary(source: &str) -> Result<crate::config::NickelDocument, ConductorError> {
    let envelope = envelope_from_source(source)?;
    let doc = crate::config::NickelDocument::try_from(envelope)?;
    doc.validate_external_data_invariant()?;
    doc.validate_payload_staging_invariant()?;
    doc.validate_builtin_tool_contracts()?;
    doc.validate_step_input_bindings()?;
    doc.validate_template_syntax()?;
    Ok(doc)
}

/// Converts a runtime config document into the latest-schema wire envelope.
///
/// This is the encode-direction boundary entry point: the `From` bridges in
/// `v_latest` apply boundary defaults, so the conversion is driven from inside
/// `versions/` and the caller never names the `*Latest` type it receives.
///
/// The caller is responsible for validating the `content_map` subset
/// `external_data` invariant first (see [`encode_document`]).
pub(crate) fn into_boundary(
    document: crate::config::NickelDocument,
) -> v_latest::NickelEnvelopeLatest {
    document.into()
}

/// Converts a runtime config document into the latest-schema wire envelope
/// with every conductor-owned runtime setting stated, defaults included.
///
/// This is the encode direction for machine-generated documents. The ordinary
/// [`into_boundary`] keeps a user document minimal by omitting default values;
/// a generated document records the effective policy in full, so a reader does
/// not have to know this build's defaults to know what it asked for.
///
/// # Errors
///
/// Returns a message when a runtime path cannot be spelled in the text
/// document (a non-UTF-8 step-outputs path).
pub(crate) fn into_boundary_explicit(
    document: crate::config::NickelDocument,
) -> Result<v_latest::NickelEnvelopeLatest, String> {
    let runtime = document.runtime.clone().into_value();
    let mut envelope = v_latest::NickelEnvelopeLatest::from(document);
    envelope.runtime = mediapm_utils::Value::Raw::Stated(
        v_latest::ConductorRuntimeConfigLatest::from_runtime_explicit(runtime)?,
    );
    Ok(envelope)
}

/// Returns the schema version marker of the active boundary family.
///
/// Replaces direct use of the `NICKEL_VERSION_LATEST` constant outside
/// `versions/`, so the marker is read through the version module rather than
/// imported from it.
#[must_use]
pub fn latest_version() -> u32 {
    v_latest::NICKEL_VERSION_LATEST
}

/// Loads, merges, and resolves every configuration document at `paths`.
///
/// This is the multi-document entry point. Merging is presence-preserving
/// (explicit beats implicit) and therefore operates on the raw wire envelope,
/// so it lives in `merge`. Routing load and merge through a single call
/// keeps `merge::SourceDocument` — and the `*Latest` type it wraps —
/// unnameable from outside `versions/`.
///
/// # Errors
///
/// Returns [`ConductorError::Io`] when a document cannot be read,
/// [`ConductorError::Serialization`] when a document is not valid UTF-8 or
/// fails Nickel evaluation/migration, and [`ConductorError::Workflow`] when
/// the merged documents conflict or violate the `content_map` subset
/// `external_data` invariant.
pub fn merge_document_sources(
    config_sources: &[ConfigSource],
) -> Result<crate::config::NickelDocument, ConductorError> {
    let sources = config_sources.iter().map(merge::load_source).collect::<Result<Vec<_>, _>>()?;
    merge::merge_documents(&sources)
}

/// Merges the configuration documents at `paths`, using an already-decoded
/// document for `override_path` instead of reading and evaluating that file.
///
/// The caller that decoded the document is the one that just wrote it, so the
/// value is the file's content and the merge sees the same envelope a read
/// would produce (`encode_document` renders the boundary envelope with
/// defaults materialized). Every other path is still loaded from disk, and a
/// path absent from `paths` is ignored rather than added.
///
/// # Errors
///
/// Returns the same errors as [`merge_document_sources`].
pub(crate) fn merge_document_sources_with_override(
    config_sources: &[ConfigSource],
    override_path: &Path,
    document: crate::config::NickelDocument,
) -> Result<crate::config::NickelDocument, ConductorError> {
    let envelope = into_boundary(document);
    let sources = config_sources
        .iter()
        .map(|config_source| {
            if config_source.path() == override_path {
                Ok(merge::SourceDocument {
                    source: config_source.clone(),
                    envelope: envelope.clone(),
                    source_version: latest_version(),
                })
            } else {
                merge::load_source(config_source)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    merge::merge_documents(&sources)
}

/// Loads the restrictive instance-key policy from the given documents.
///
/// An empty document list means the built-in policy. Merging goes through
/// [`merge_document_sources`], so two documents that state different policy
/// booleans are resolved by the same rule as every other runtime field.
///
/// # Errors
///
/// Returns the same errors as [`merge_document_sources`].
pub(crate) fn merged_instance_key_secret_config(
    config_sources: &[ConfigSource],
) -> Result<crate::config::InstanceKeySecretConfig, ConductorError> {
    if config_sources.is_empty() {
        return Ok(crate::config::InstanceKeySecretConfig::default());
    }
    Ok(merge_document_sources(config_sources)?
        .runtime
        .value()
        .conductor
        .instance_key_secret
        .clone())
}

/// Restores human-readable fields from the document previously written at
/// `previous_path` onto `outgoing`.
///
/// `external_data` descriptions and workflow `display_name`/`description` are
/// not derivable from the resolved document, so re-saving a rebuilt document
/// would otherwise drop them. Only fields that are currently `None` on
/// `outgoing` are filled: an explicit outgoing value always wins.
///
/// # Errors
///
/// Returns [`ConductorError::Io`] when the previous document cannot be read,
/// and [`ConductorError::Serialization`] when it is not valid UTF-8 or fails
/// Nickel evaluation/migration. Callers that treat an absent or unreadable
/// previous document as "nothing to preserve" should discard this error.
pub(crate) fn restore_readable_fields(
    outgoing: &mut crate::config::NickelDocument,
    previous_path: &Path,
) -> Result<(), ConductorError> {
    // One document read for its human-readable fields: no rank is involved,
    // so the source carries the ordinary user footing.
    let previous = merge::load_source(&ConfigSource::user(previous_path))?;
    merge::preserve_readable_fields(outgoing, &previous.envelope);
    Ok(())
}

// ---------------------------------------------------------------------------
// Document encoding / decoding (inlined from the removed iso.rs)
// ---------------------------------------------------------------------------

/// Encodes one configuration document to Nickel source bytes.
///
/// The document is first validated (the `content_map` ⊆ `external_data`
/// invariant and the payload-staging invariant), converted to a latest-schema
/// envelope, then rendered as Nickel source.
///
/// The document-level staging default is written only when it differs from
/// `in_place`, the value an absent field already means, and a per-tool strategy
/// equal to the default is omitted. That is what keeps a user document
/// loadable: mediapm merges the user's document over the generated one, the
/// merge rejects a field set to two different values, and a generated default
/// the generator invented would collide with a user document that states
/// `copy`.
///
/// Those two invariants are enforced here as well as at load, because a build
/// that writes a document it cannot read is worse than one that refuses to
/// write it: the generated-document loader discards an unreadable file and
/// regenerates, so the only trace of the mismatch would be a warning and a full
/// re-provision.
///
/// A `builtin` spec's id is not validated in either direction. It names a
/// runner the document does not own, so the answer lives where the runners do:
/// a run refuses an id neither this build nor its host supplies before its
/// first step.
///
/// # Errors
///
/// Returns [`ConductorError`] when the document cannot be converted to the
/// latest schema, validation fails, or Nickel rendering fails.
pub fn encode_document(document: crate::config::NickelDocument) -> Result<Vec<u8>, ConductorError> {
    encode_document_with(document, false)
}

/// Encodes one configuration document with every conductor-owned runtime
/// setting stated, defaults included.
///
/// This is the encode path for machine-generated documents: the same validation
/// and rendering as [`encode_document`], but the runtime block is written in
/// full instead of omitting values equal to their defaults. Tools keep the
/// ordinary minimal encoding, so a generated default never collides with a user
/// document that states another value.
///
/// # Errors
///
/// Returns [`ConductorError`] when the document cannot be converted to the
/// latest schema, validation fails, or Nickel rendering fails.
pub fn encode_document_explicit(
    document: crate::config::NickelDocument,
) -> Result<Vec<u8>, ConductorError> {
    encode_document_with(document, true)
}

/// One schema field an all-explicit configuration document deliberately
/// omits.
///
/// The exception lists below are the only accepted reason for an explicit
/// document to leave a schema field out. Adding an entry needs an owner
/// justification recorded in [`reason`](Self::reason): the all-explicit ruling
/// exists so a reader never has to know this build's defaults, and an
/// unjustified omission puts that back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExplicitFieldException {
    /// Dotted path of the field within the document.
    pub field: &'static str,
    /// Why the field is omitted; empty is refused by the coverage test.
    pub reason: &'static str,
}

/// Schema fields `conductor.ncl` deliberately leaves out of its explicit
/// default.
///
/// The whole document is the exception: it is user-owned intent, so a missing
/// file is created as the minimal schema-valid document
/// ([`encode_user_document`]) rather than an all-explicit one. An all-explicit
/// user footing at rank 0 would outrank the generated document in the ranked
/// merge for values the owner never chose, permanently pinning this build's
/// defaults above the generated values.
pub const CONDUCTOR_USER_DOCUMENT_EXPLICIT_EXCEPTIONS: &[ExplicitFieldException] =
    &[ExplicitFieldException {
        field: "*",
        reason: "user-owned intent: a missing file is created as the minimal schema-valid \
                 document, because an all-explicit user footing would outrank the generated \
                 document in the ranked merge for values the owner never chose",
    }];

/// Schema fields `conductor.generated.ncl` deliberately leaves out of its
/// explicit form.
///
/// Empty: the generated document is machine-owned, so every schema field is
/// written and a reader never has to know this build's defaults.
pub const CONDUCTOR_GENERATED_DOCUMENT_EXPLICIT_EXCEPTIONS: &[ExplicitFieldException] = &[];

/// Encodes the minimal schema-valid user document, `{ version = <latest> }`.
///
/// The user document is intent, not machine state: every field but the
/// version marker has a contract default, so the created file states nothing
/// the owner did not choose. This is the documented exception to the
/// all-explicit ruling ([`CONDUCTOR_USER_DOCUMENT_EXPLICIT_EXCEPTIONS`]).
///
/// Unlike a machine-owned document, the result carries no generated-file
/// banner: the file belongs to its owner and is written once when missing,
/// never rewritten.
///
/// # Errors
///
/// Returns [`ConductorError`] when Nickel rendering fails.
pub fn encode_user_document() -> Result<Vec<u8>, ConductorError> {
    let minimal = serde_json::json!({ "version": latest_version() });
    mediapm_utils::nickel::render_document_as_nickel(&minimal, "conductor user document")
        .map_err(ConductorError::Serialization)
}

/// Encodes one configuration document with every schema field stated.
///
/// This is the all-explicit encode path for the conductor's own generated
/// documents: the top-level envelope fields are written even when empty
/// (`v_latest::NickelEnvelopeExplicit`), and the runtime block is written in
/// full from the resolved values, defaults included. The caller resolves an
/// omitted `paths.step_outputs` to the explicit path it stands for before
/// calling, because only the caller knows the directories it resolves against.
///
/// Per-entry payloads (`tools`, `workflows`, `external_data` entries) are
/// content: they are written as the document records them, and the ordinary
/// contract round trip validates their shape.
///
/// The exact encoded bytes are primed into the decode caches, so a following
/// decode of the same generated document performs no Nickel evaluation.
///
/// # Errors
///
/// Returns [`ConductorError`] when the document cannot be converted to the
/// latest schema, validation fails, or Nickel rendering fails.
pub fn encode_generated_document(
    document: crate::config::NickelDocument,
) -> Result<Vec<u8>, ConductorError> {
    document.validate_external_data_invariant()?;
    document.validate_payload_staging_invariant()?;
    let runtime = document.runtime.clone().into_value();
    let mut envelope = into_boundary(document);
    envelope.runtime = mediapm_utils::Value::Raw::Stated(
        v_latest::ConductorRuntimeConfigLatest::from_runtime_explicit(runtime)
            .map_err(ConductorError::Serialization)?,
    );
    let bytes = mediapm_utils::nickel::render_document_as_nickel(
        &v_latest::NickelEnvelopeExplicit(envelope.clone()),
        "configuration document",
    )
    .map_err(ConductorError::Serialization)?;
    let bytes = mediapm_utils::generated::prepend_banner(&bytes);
    let source = std::str::from_utf8(&bytes).map_err(|err| {
        ConductorError::Serialization(format!(
            "generated conductor document is not valid UTF-8: {err}"
        ))
    })?;
    super::nickel_io::prime_decode_caches(source, latest_version(), &envelope)?;
    Ok(bytes)
}

/// Shared body of [`encode_document`] and [`encode_document_explicit`].
fn encode_document_with(
    document: crate::config::NickelDocument,
    explicit_runtime: bool,
) -> Result<Vec<u8>, ConductorError> {
    // Validate the content_map ⊆ external_data invariant before encoding.
    // This catches missing external_data entries at encode time (first
    // save), preventing silent production of an invalid document that would
    // fail on the next decode.
    document.validate_external_data_invariant()?;
    document.validate_payload_staging_invariant()?;
    let envelope = if explicit_runtime {
        into_boundary_explicit(document).map_err(ConductorError::Serialization)?
    } else {
        into_boundary(document)
    };
    let bytes =
        mediapm_utils::nickel::render_document_as_nickel(&envelope, "configuration document")
            .map_err(ConductorError::Serialization)?;
    // Stamp every machine-written document with the shared generated-file
    // banner. All save paths (CLI export, standalone machine-doc save,
    // mediapm reconcile/synthesis) route through this function, so the
    // banner text is identical everywhere. `#` comment lines are ignored by
    // the Nickel evaluator, so decode is unaffected and `encode → decode →
    // encode` is byte-stable (see `encode_document_banner_round_trip_byte_stable`).
    Ok(mediapm_utils::generated::prepend_banner(&bytes))
}

/// Decodes bytes through the embedded Nickel migration wrapper into a runtime
/// config document.
///
/// The input bytes are interpreted as UTF-8 Nickel source, evaluated through
/// the versioned migration pipeline, and deserialized into a `NickelDocument`.
///
/// # Errors
///
/// Returns [`ConductorError`] when the bytes are not valid UTF-8, Nickel
/// evaluation fails, or the document does not match the expected schema.
pub fn decode_document(bytes: &[u8]) -> Result<crate::config::NickelDocument, ConductorError> {
    let source = std::str::from_utf8(bytes).map_err(|err| {
        ConductorError::Serialization(format!("document source is not valid UTF-8: {err}"))
    })?;
    from_boundary(source)
}

/// Applies v6->v7 Rust-side migration normalization for v6 source documents.
///
/// - Refuses any binding named `option_args` (R73), naming `trailing_args`.
/// - For bindings whose tool declares the input as `string_list`, parses a
///   scalar string binding as a JSON string array and converts it to an array
///   binding. Parse failures error naming the owning context, input, and
///   offending text (R71).
/// - Non-list bindings are left as strings.
///
/// Applied to both workflow step inputs and tool `default_inputs` so a v6
/// list-kind string binding is migrated everywhere it can appear.
fn apply_v6_to_v7_migration_pass(
    envelope: &mut v_latest::NickelEnvelopeLatest,
) -> Result<(), ConductorError> {
    fn migrate_binding(
        context: &str,
        input_name: &str,
        binding: &mut v_latest::InputBindingLatest,
        declared_kind: Option<v_latest::ToolInputKindLatest>,
    ) -> Result<(), ConductorError> {
        if input_name == "option_args" {
            return Err(ConductorError::Workflow(format!(
                "{context} binds deprecated input 'option_args'; use 'trailing_args' instead"
            )));
        }

        if matches!(declared_kind, Some(v_latest::ToolInputKindLatest::StringList))
            && let v_latest::InputBindingLatest::String(text) = binding
        {
            let parsed: Vec<String> = serde_json::from_str(text).map_err(|err| {
                ConductorError::Workflow(format!(
                    "{context} input '{input_name}' is declared as string_list but \
                         its v6 string binding is not a JSON string array: {err}; offending text: {text:?}"
                ))
            })?;
            *binding = v_latest::InputBindingLatest::Vec(parsed);
        }
        Ok(())
    }

    if let Some(tools) = envelope.tools.as_stated_mut() {
        let tool_names: Vec<String> = tools.keys().cloned().collect();
        for tool_name in tool_names {
            let Some(tool) = tools.get_mut(&tool_name) else {
                continue;
            };
            let input_specs = tool.inputs.clone();
            if let Some(default_inputs) = tool.default_inputs.as_stated_mut() {
                for (input_name, binding) in default_inputs.iter_mut() {
                    let declared_kind = input_specs
                        .as_stated()
                        .and_then(|m| m.get(input_name))
                        .and_then(|spec| spec.kind.as_stated().copied());
                    let context = format!("tool '{tool_name}' default_inputs");
                    migrate_binding(&context, input_name, binding, declared_kind)?;
                }
            }
        }
    }

    let tools_for_lookup = envelope.tools.as_stated().cloned();
    if let Some(workflows) = envelope.workflows.as_stated_mut() {
        for workflow in workflows.iter_mut() {
            let workflow_name = workflow.name.clone();
            if let Some(steps) = workflow.steps.as_stated_mut() {
                for step in steps.iter_mut() {
                    let tool_spec =
                        tools_for_lookup.as_ref().and_then(|tools| tools.get(&step.tool));
                    if let Some(inputs) = step.inputs.as_stated_mut() {
                        for (input_name, binding) in inputs.iter_mut() {
                            let declared_kind = tool_spec
                                .and_then(|tool| tool.inputs.as_stated())
                                .and_then(|inputs| inputs.get(input_name))
                                .and_then(|spec| spec.kind.as_stated().copied());
                            let context = format!("workflow '{workflow_name}' step '{}'", step.id);
                            migrate_binding(&context, input_name, binding, declared_kind)?;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// Evaluates a Nickel config source to the latest envelope and applies Rust-side
/// migration post-passes for v6 source documents (R71/R73, v6->v7).
fn envelope_from_source(source: &str) -> Result<v_latest::NickelEnvelopeLatest, ConductorError> {
    Ok(envelope_from_source_with_version(source)?.1)
}

/// Evaluates a Nickel config source and returns its source schema version
/// alongside the latest envelope.
///
/// The version is returned because multi-document loading defers the v6->v7
/// Rust-side pass until after merging: a v6 tool declaration and a v6 step
/// binding may live in different documents, so only the merged envelope knows
/// the declared input kind.
fn envelope_from_source_with_version(
    source: &str,
) -> Result<(u32, v_latest::NickelEnvelopeLatest), ConductorError> {
    let source_version = super::nickel_io::evaluate_source_version(source)?;
    let mut envelope: v_latest::NickelEnvelopeLatest =
        evaluate_document_source(source, "configuration document")?;
    // Plan/contract scope is v6->v7 only; Nickel handles structural migration
    // for older versions.
    if source_version == 6 {
        apply_v6_to_v7_migration_pass(&mut envelope)?;
    }
    Ok((source_version, envelope))
}

/// Decodes bytes through the embedded Nickel migration wrapper into the raw
/// latest-schema wire envelope and its source schema version, WITHOUT applying
/// boundary defaults.
///
/// This preserves field presence (which fields were explicitly written in the
/// source document) for callers that must distinguish explicit from implicit
/// values, notably multi-document merging.  Presence-preserving fields:
/// `external_data` descriptions, workflow `display_name`/`description`, and
/// `external_data.save` (absent = implicit `Saved`).
///
/// # Errors
///
/// Returns [`ConductorError`] when the bytes are not valid UTF-8 or Nickel
/// evaluation/migration fails.
pub(crate) fn decode_document_envelope(
    bytes: &[u8],
) -> Result<(u32, v_latest::NickelEnvelopeLatest), ConductorError> {
    let source = std::str::from_utf8(bytes).map_err(|err| {
        ConductorError::Serialization(format!("document source is not valid UTF-8: {err}"))
    })?;
    envelope_from_source_with_version(source)
}

/// Evaluates one Nickel document source to schema v1 through the embedded
/// migration pipeline and applies `validate_document_v1` to the result.
///
/// This is the version-locked validation path for the legacy v1 surface. The
/// runtime decode pipeline never applies v1 contracts directly (v1 documents
/// are always migrated forward to the latest schema), so this helper exists
/// for tests that must prove the v1 contract itself: strictness rejections
/// (S-B1..S-B5), R2 known-good round-trips, and R3 v2→v1 migration output.
///
/// `migrate_to 1` is the identity on v1 inputs, so this helper doubles as a
/// direct v1 validator for already-v1 documents.
///
/// # Errors
///
/// Returns [`ConductorError`] when the source fails to evaluate or when
/// migration output violates the v1 envelope contract.
pub fn validate_v1_document(source: &str) -> Result<serde_json::Value, ConductorError> {
    migrate_document_source_to_version(source, 1, "configuration document")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{NickelDocument, ToolKindSpec, ToolSpec};

    /// A `builtin` spec may name an id this build does not ship.
    ///
    /// The document layer has no registry to judge one against, and a host
    /// program legitimately registers runners for ids this build cannot know,
    /// so a decode that rejected them would make every host document unreadable.
    /// Whether a run can dispatch an id is answered when the run starts, against
    /// this build's builtins plus the host's runners.
    #[test]
    fn strict_a_decode_carries_a_host_builtin_id_through() {
        let mut document = NickelDocument::default();
        document.tools.value_mut().insert(
            "retag@v1".to_string(),
            ToolSpec {
                kind: ToolKindSpec::Builtin { builtin_id: "host-retag@v1".to_string() },
                name: "retag".to_string(),
                ..ToolSpec::default()
            },
        );

        let bytes = encode_document(document).expect("encode a document naming a host builtin");
        let decoded = decode_document(&bytes).expect("a host builtin id must load");

        assert_eq!(
            decoded.tools.value()["retag@v1"].kind,
            ToolKindSpec::Builtin { builtin_id: "host-retag@v1".to_string() },
            "the id the document named must survive the decode unchanged",
        );
    }

    /// Per-type latest contract files are split by type (not full copies).
    #[test]
    fn exported_config_contracts_are_self_contained_version_files() {
        let sources: std::collections::BTreeMap<&str, &str> =
            contract_sources().iter().copied().collect();
        let mut expected: Vec<String> = std::iter::once("config/mod.ncl".to_string())
            .chain((1..=17).map(|version| format!("config/v{version}.ncl")))
            .collect();
        expected.sort();
        let actual: Vec<String> = sources.keys().map(|name| (*name).to_string()).collect();
        assert_eq!(actual, expected, "contract sources must be flat config/ version files");
        for version in 1..=17 {
            let name = format!("config/v{version}.ncl");
            let source = sources.get(name.as_str()).expect("missing version source");
            assert!(
                !source.contains("import \"../") && !source.contains("import \"versions/"),
                "{name} must be self-contained (no fragment/version-dir imports): {name}"
            );
        }
        let mod_ncl = sources.get("config/mod.ncl").expect("missing mod.ncl");
        assert!(
            !mod_ncl.contains("import \"versions/"),
            "mod.ncl must import version files by relative name"
        );
    }

    /// Every file the registry imports is one the export can publish, and every
    /// exported file is reachable from the registry through Nickel imports.
    ///
    /// `mod.ncl` imports version modules by name, and the latest version
    /// assembler imports per-type modules. An export missing any reachable file
    /// cannot be evaluated — the only reason to write a contract out. The check
    /// reads source imports, so a file added without a matching export entry (or
    /// an orphan export entry) fails rather than drifting.
    #[test]
    fn strict_the_registry_imports_only_files_the_export_carries() {
        fn resolve_import(importing: &str, imported: &str) -> String {
            let base = std::path::Path::new(importing).parent().unwrap_or(std::path::Path::new(""));
            let mut parts: Vec<String> = Vec::new();
            for part in base.join(imported).components() {
                match part {
                    std::path::Component::Normal(s) => parts.push(s.to_string_lossy().into_owned()),
                    std::path::Component::ParentDir => {
                        parts.pop();
                    }
                    _ => {}
                }
            }
            parts.join("/")
        }

        let published: std::collections::BTreeMap<&str, &str> =
            contract_sources().iter().copied().collect();
        let mut reachable: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        let mut queue: std::collections::VecDeque<String> = std::collections::VecDeque::new();
        queue.push_back("config/mod.ncl".to_string());
        reachable.insert("config/mod.ncl".to_string());
        while let Some(name) = queue.pop_front() {
            let source = published
                .get(name.as_str())
                .unwrap_or_else(|| panic!("reachable file '{name}' is not published"));
            for segment in source.split("import \"").skip(1) {
                let Some(imported) = segment.split('"').next() else {
                    continue;
                };
                let resolved = resolve_import(&name, imported);
                assert!(
                    published.contains_key(resolved.as_str()),
                    "{name} imports '{imported}' (resolved '{resolved}'), which contract_sources() does not publish"
                );
                if reachable.insert(resolved.clone()) {
                    queue.push_back(resolved);
                }
            }
        }
        assert!(reachable.len() > 1, "mod.ncl must import at least one version module");
        let published_names: std::collections::BTreeSet<String> =
            published.keys().map(|name| (*name).to_string()).collect();
        assert_eq!(
            reachable, published_names,
            "the export must contain exactly the registry and files reachable from it"
        );
    }

    /// Downgrading to v3 records on every tool the strategy it staged by, and
    /// leaves the rest of the document runtime alone.
    ///
    /// v3 has nowhere to state a document-wide default, so a hop that merely
    /// dropped the field would leave every inheriting tool staging in place — a
    /// silent behaviour change for a document written against v4. The result
    /// also has to be a v3 document: this evaluates through the target
    /// contract, so a hop that produced a shape v3 rejects fails here.
    ///
    /// v4 differs from v3 by exactly one field, and it lives inside the document
    /// runtime, so the hop has to remove that field rather than the record: v3
    /// still declares `retry_impure` and the inherited environment names, and a
    /// downgrade that dropped them would lose configuration neither document
    /// asked to change.
    #[test]
    fn regression_downgrading_to_v3_materializes_the_document_default() {
        let source = r#"{
            version = 4,
            tools = {
                "bare" = { kind = "executable", name = "bare", command = ["true"] },
                "empty_runtime" = {
                    kind = "executable",
                    name = "empty_runtime",
                    command = ["true"],
                    runtime = {},
                },
                "states" = {
                    kind = "executable",
                    name = "states",
                    command = ["true"],
                    runtime = { payload_staging = "copy" },
                },
            },
            runtime = {
                retry_impure = true,
                environment = {
                    platform_inherited_env_vars = { linux = ["MEDIAPM_TEST_INHERITED"] },
                },
                payload_staging = "hard_link",
            },
        }"#;
        let downgraded: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                source,
                3,
                "configuration document",
            )
            .expect("a v4 document must migrate down to v3");
        assert_eq!(downgraded["version"].as_f64(), Some(3.0), "the hop stamps v3");
        for tool in ["bare", "empty_runtime"] {
            assert_eq!(
                downgraded["tools"][tool]["runtime"]["payload_staging"], "hard_link",
                "a tool that inherited the default must carry it under v3: {downgraded}"
            );
        }
        assert_eq!(
            downgraded["tools"]["states"]["runtime"]["payload_staging"], "copy",
            "a tool that stated a strategy keeps it: {downgraded}"
        );
        assert!(
            downgraded["runtime"].get("payload_staging").is_none(),
            "v3 has no document-level default, so the hop drops it: {}",
            downgraded["runtime"]
        );
        assert_eq!(
            downgraded["runtime"]["retry_impure"].as_bool(),
            Some(true),
            "the hop drops one field of the document runtime, not the runtime: {downgraded}"
        );
        assert_eq!(
            downgraded["runtime"]["environment"]["platform_inherited_env_vars"]["linux"][0],
            "MEDIAPM_TEST_INHERITED",
            "a name the document inherited must survive the downgrade: {downgraded}"
        );
    }

    /// The same hop leaves `in_place` absent, because that is what v3 already
    /// means by an absent field.
    #[test]
    fn regression_downgrading_to_v3_leaves_in_place_absent() {
        let source = r#"{
            version = 4,
            tools = {
                "t" = { kind = "executable", name = "t", command = ["true"] },
            },
        }"#;
        let downgraded: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                source,
                3,
                "configuration document",
            )
            .expect("a v4 document must migrate down to v3");
        assert!(
            downgraded["tools"]["t"].get("payload_staging").is_none()
                && downgraded["tools"]["t"]
                    .get("runtime")
                    .and_then(|runtime| runtime.get("payload_staging"))
                    .is_none(),
            "in_place is what v3 means by absent, so the hop writes nothing: {downgraded}"
        );
    }

    /// T1: v4→v5 migration folds folder layout into capture tokens for tool and step outputs.
    #[test]
    fn t1_v4_to_v5_migrates_folder_capture_layout_tokens() {
        let source = r#"{
            version = 4,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    outputs = {
                        "a" = { name = "a", capture = "folder:out", include_topmost_folder = false },
                        "b" = { name = "b", capture = "folder:out", include_topmost_folder = true },
                        "c" = { name = "c", capture = "folder:out" },
                        "d" = { name = "d", capture = "folder_regex:^a:b:(.+)$", include_topmost_folder = false },
                        "e" = { name = "e", capture = "folder_regex:^a:b:(.+)$", include_topmost_folder = true },
                        "f" = { name = "f", capture = "folder_regex:^a:b:(.+)$" },
                        "g" = { name = "g", capture = "file:out.txt", include_topmost_folder = false },
                    },
                },
            },
            workflows = [
                {
                    name = "w",
                    steps = [
                        {
                            id = "s",
                            tool = "t",
                            outputs = {
                                "x" = { name = "x", capture = "folder:step", include_topmost_folder = false },
                            },
                        },
                    ],
                },
            ],
        }"#;
        let migrated: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                source,
                5,
                "configuration document",
            )
            .expect("v4 document must migrate to v5");
        assert_eq!(migrated["version"].as_f64(), Some(5.0));
        let outputs = &migrated["tools"]["t"]["outputs"];
        assert_eq!(outputs["a"]["capture"], "folder_flat:out");
        assert!(outputs["a"].get("include_topmost_folder").is_none());
        assert_eq!(outputs["b"]["capture"], "folder:out");
        assert!(outputs["b"].get("include_topmost_folder").is_none());
        assert_eq!(outputs["c"]["capture"], "folder:out");
        assert!(outputs["c"].get("include_topmost_folder").is_none());
        assert_eq!(outputs["d"]["capture"], "folder_flat_regex:^a:b:(.+)$");
        assert_eq!(outputs["e"]["capture"], "folder_regex:^a:b:(.+)$");
        assert_eq!(outputs["f"]["capture"], "folder_regex:^a:b:(.+)$");
        assert_eq!(outputs["g"]["capture"], "file:out.txt");
        assert!(outputs["g"].get("include_topmost_folder").is_none());
        let step_out = &migrated["workflows"][0]["steps"][0]["outputs"]["x"];
        assert_eq!(step_out["capture"], "folder_flat:step");
        assert!(step_out.get("include_topmost_folder").is_none());
    }

    /// T1: v5→v4 migration restores `include_topmost_folder` from folder layout tokens.
    #[test]
    fn t1_v5_to_v4_migrates_folder_capture_layout_tokens() {
        let source = r#"{
            version = 5,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    outputs = {
                        "a" = { name = "a", capture = "folder_flat:out" },
                        "b" = { name = "b", capture = "folder:out" },
                        "c" = { name = "c", capture = "folder_flat_regex:^a:b:(.+)$" },
                        "d" = { name = "d", capture = "folder_regex:^a:b:(.+)$" },
                        "e" = { name = "e", capture = "file:out.txt" },
                    },
                },
            },
            workflows = [
                {
                    name = "w",
                    steps = [
                        {
                            id = "s",
                            tool = "t",
                            outputs = {
                                "x" = { name = "x", capture = "folder_flat:step" },
                            },
                        },
                    ],
                },
            ],
        }"#;
        let migrated: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                source,
                4,
                "configuration document",
            )
            .expect("v5 document must migrate down to v4");
        assert_eq!(migrated["version"].as_f64(), Some(4.0));
        let outputs = &migrated["tools"]["t"]["outputs"];
        assert_eq!(outputs["a"]["capture"], "folder:out");
        assert_eq!(outputs["a"]["include_topmost_folder"], false);
        assert_eq!(outputs["b"]["capture"], "folder:out");
        assert!(
            outputs["b"].get("include_topmost_folder").is_none()
                || outputs["b"]["include_topmost_folder"] == serde_json::json!(true)
        );
        assert_eq!(outputs["c"]["capture"], "folder_regex:^a:b:(.+)$");
        assert_eq!(outputs["c"]["include_topmost_folder"], false);
        assert_eq!(outputs["d"]["capture"], "folder_regex:^a:b:(.+)$");
        assert!(
            outputs["d"].get("include_topmost_folder").is_none()
                || outputs["d"]["include_topmost_folder"] == serde_json::json!(true)
        );
        assert_eq!(outputs["e"]["capture"], "file:out.txt");
        assert!(
            outputs["e"].get("include_topmost_folder").is_none()
                || outputs["e"]["include_topmost_folder"] == serde_json::json!(true)
        );
        let step_out = &migrated["workflows"][0]["steps"][0]["outputs"]["x"];
        assert_eq!(step_out["capture"], "folder:step");
        assert_eq!(step_out["include_topmost_folder"], false);
    }

    /// T1: v4↔v5 migration preserves remainder after first `:` and round-trips semantics.
    #[test]
    fn t1_v4_v5_folder_capture_migration_round_trips() {
        let v4_source = r#"{
            version = 4,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    outputs = {
                        "a" = { name = "a", capture = "folder_regex:^foo:bar:(.+)$", include_topmost_folder = false },
                        "b" = { name = "b", capture = "folder_regex:^foo:bar:(.+)$", include_topmost_folder = true },
                    },
                },
            },
        }"#;
        let to_v5: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                v4_source,
                5,
                "configuration document",
            )
            .expect("v4->v5");
        assert_eq!(
            to_v5["tools"]["t"]["outputs"]["a"]["capture"],
            "folder_flat_regex:^foo:bar:(.+)$"
        );
        assert_eq!(to_v5["tools"]["t"]["outputs"]["b"]["capture"], "folder_regex:^foo:bar:(.+)$");

        let v5_source = r#"{
            version = 5,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    outputs = {
                        "a" = { name = "a", capture = "folder_flat_regex:^foo:bar:(.+)$" },
                        "b" = { name = "b", capture = "folder_regex:^foo:bar:(.+)$" },
                    },
                },
            },
        }"#;
        let to_v4: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                v5_source,
                4,
                "configuration document",
            )
            .expect("v5->v4");
        assert_eq!(to_v4["tools"]["t"]["outputs"]["a"]["capture"], "folder_regex:^foo:bar:(.+)$");
        assert_eq!(to_v4["tools"]["t"]["outputs"]["a"]["include_topmost_folder"], false);
        assert_eq!(to_v4["tools"]["t"]["outputs"]["b"]["capture"], "folder_regex:^foo:bar:(.+)$");
        assert!(
            to_v4["tools"]["t"]["outputs"]["b"].get("include_topmost_folder").is_none()
                || to_v4["tools"]["t"]["outputs"]["b"]["include_topmost_folder"]
                    == serde_json::json!(true)
        );

        // And migrating the downgraded result back to v5 preserves the layout tokens.
        let roundtripped_v5: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                v5_source,
                5,
                "configuration document",
            )
            .expect("v5 identity");
        assert_eq!(
            roundtripped_v5["tools"]["t"]["outputs"]["a"]["capture"],
            "folder_flat_regex:^foo:bar:(.+)$"
        );
        assert_eq!(
            roundtripped_v5["tools"]["t"]["outputs"]["b"]["capture"],
            "folder_regex:^foo:bar:(.+)$"
        );
    }

    /// T1: v5 config documents accept all 8 capture tokens and reject unknown/empty-remainder tokens at boundary.
    #[test]
    fn t1_v5_capture_tokens_parse_and_reject_as_specified() {
        let ok = |capture: &str| {
            format!(
                r#"{{
                    version = 5,
                    tools = {{
                        "t" = {{
                            kind = "executable",
                            name = "t",
                            command = ["true"],
                            outputs = {{
                                "o" = {{ name = "o", capture = "{capture}" }},
                            }},
                        }},
                    }},
                }}"#
            )
        };
        for capture in [
            "stdout",
            "stderr",
            "process_code",
            "file:out.txt",
            "file_regex:^out.+$",
            "folder:out",
            "folder_flat:out",
            "folder_regex:^out/.+$",
            "folder_flat_regex:^foo:bar:(.+)$",
        ] {
            decode_document(ok(capture).as_bytes())
                .unwrap_or_else(|err| panic!("v5 should accept capture {capture:?}: {err}"));
        }

        for capture in ["bogus:x", "folder_flat:", "folder_flat_regex:", "unknown:value"] {
            let err = decode_document(ok(capture).as_bytes()).expect_err("must reject");
            let msg = err.to_string();
            assert!(
                msg.contains(capture)
                    || msg.contains("unknown capture kind prefix")
                    || msg.contains("capture token must not have an empty remainder")
                    || msg.contains("empty"),
                "error should name the token/problem for {capture:?}: {msg}"
            );
        }
    }

    /// T1: v5 rejects `include_topmost_folder` as an unknown field. مارچ
    #[test]
    fn t1_v5_contract_rejects_include_topmost_folder() {
        let source = r#"{
            version = 5,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    outputs = {
                        "o" = { name = "o", capture = "folder:out", include_topmost_folder = false },
                    },
                },
            },
        }"#;
        let err =
            decode_document(source.as_bytes()).expect_err("v5 must reject include_topmost_folder");
        let msg = err.to_string();
        assert!(
            msg.contains("include_topmost_folder")
                || msg.contains("extra field")
                || msg.contains("unknown"),
            "error should mention unknown field: {msg}"
        );
    }

    /// v5↔v6 migration normalizes tool `max_concurrent_calls` unlimited representation.
    #[test]
    fn v5_v6_migration_normalizes_tool_max_concurrent_calls_unlimited() {
        let v5_source = r#"{
            version = 5,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    runtime = { max_concurrent_calls = 0 },
                },
            },
        }"#;
        let to_v6: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                v5_source,
                6,
                "configuration document",
            )
            .expect("v5->v6 must migrate max_concurrent_calls 0 to null");
        assert_eq!(to_v6["version"].as_f64(), Some(6.0));
        assert_eq!(
            to_v6["tools"]["t"]["runtime"]["max_concurrent_calls"],
            serde_json::Value::Null,
            "v5 unlimited (0) must become v6 unlimited (null)"
        );
        // Different whitespace avoids the migration cache entry written by the
        // serde_json::Value migration above, so decode_document deserializes the
        // latest struct form directly.
        let v5_source_for_decode = r#"{
            version = 5,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    runtime = { max_concurrent_calls = 0, },
                },
            },
        }"#;
        let decoded = decode_document(v5_source_for_decode.as_bytes())
            .expect("migrated v5 document must validate as latest v6");
        assert_eq!(
            *decoded.tools.value()["t"].runtime.value().max_concurrent_calls.value(),
            None,
            "decoded latest document must represent unlimited as None"
        );

        let v6_source = r#"{
            version = 6,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    runtime = { max_concurrent_calls = null },
                },
            },
        }"#;
        let to_v5: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                v6_source,
                5,
                "configuration document",
            )
            .expect("v6->v5 must migrate max_concurrent_calls null to 0");
        assert_eq!(to_v5["version"].as_f64(), Some(5.0));
        assert_eq!(
            to_v5["tools"]["t"]["runtime"]["max_concurrent_calls"].as_f64(),
            Some(0.0),
            "v6 unlimited (null) must become v5 unlimited (0)"
        );
    }

    #[test]
    fn v7_array_binding_round_trips_through_load_serialize() {
        let source = r#"{
            version = 7,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["echo"],
                    inputs = { "text" = { kind = "string_list", required = true } },
                },
            },
            workflows = [
                {
                    name = "default",
                    steps = [
                        { id = "s1", tool = "t", inputs = { "text" = ["hello", "world"] } },
                    ],
                },
            ],
        }"#;
        let doc = decode_document(source.as_bytes()).expect("v7 array binding must load");
        let binding = doc.workflows.value()[0].steps.value()[0]
            .inputs
            .value()
            .get("text")
            .expect("text binding");
        assert_eq!(
            binding,
            &crate::config::InputBinding::Vec(vec!["hello".to_string(), "world".to_string()])
        );

        let encoded = encode_document(doc).expect("encode");
        let decoded = decode_document(&encoded).expect("round trip decode");
        assert_eq!(
            decoded.workflows.value()[0].steps.value()[0].inputs.value().get("text"),
            Some(&crate::config::InputBinding::Vec(vec!["hello".to_string(), "world".to_string()]))
        );
    }

    #[test]
    fn v7_scalar_bound_to_string_list_input_is_load_error() {
        let source = r#"{
            version = 7,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    inputs = { "args" = { kind = "string_list", required = true } },
                },
            },
            workflows = [
                {
                    name = "default",
                    steps = [
                        { id = "s1", tool = "t", inputs = { "args" = "not-an-array" } },
                    ],
                },
            ],
        }"#;
        let err =
            decode_document(source.as_bytes()).expect_err("scalar into string_list must fail");
        let msg = err.to_string();
        assert!(msg.contains("string_list"), "error should name the kind: {msg}");
        assert!(msg.contains("args"), "error should name the input: {msg}");
    }

    #[test]
    fn v7_array_bound_to_string_input_is_load_error() {
        let source = r#"{
            version = 7,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    inputs = { "name" = { kind = "string", required = true } },
                },
            },
            workflows = [
                {
                    name = "default",
                    steps = [
                        { id = "s1", tool = "t", inputs = { "name" = ["a", "b"] } },
                    ],
                },
            ],
        }"#;
        let err = decode_document(source.as_bytes()).expect_err("array into string must fail");
        let msg = err.to_string();
        assert!(msg.contains("name"), "error should name the input: {msg}");
        assert!(msg.contains("array"), "error should mention array: {msg}");
    }

    #[test]
    fn v6_to_v7_migration_converts_only_list_kind_bindings() {
        let source = r#"{
            version = 6,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    inputs = {
                        "args" = { kind = "string_list", required = true },
                        "label" = { kind = "string", required = true },
                    },
                },
            },
            workflows = [
                {
                    name = "default",
                    steps = [
                        {
                            id = "s1",
                            tool = "t",
                            inputs = {
                                "args" = "[\"--flag\",\"value\"]",
                                "label" = "[\"not\",\"a\",\"list\"]",
                            },
                        },
                    ],
                },
            ],
        }"#;
        let doc = decode_document(source.as_bytes()).expect("v6 doc must migrate");
        let step = &doc.workflows.value()[0].steps.value()[0];
        assert_eq!(
            step.inputs.value().get("args"),
            Some(&crate::config::InputBinding::Vec(vec![
                "--flag".to_string(),
                "value".to_string()
            ])),
            "list-kind binding must become an array"
        );
        assert_eq!(
            step.inputs.value().get("label"),
            Some(&crate::config::InputBinding::String("[\"not\",\"a\",\"list\"]".to_string())),
            "json-looking string bound to a plain string input must stay a string"
        );
    }

    #[test]
    fn v6_split_document_string_list_binding_migrates_after_merge() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let generated = dir.path().join("conductor.generated.ncl");
        let user = dir.path().join("conductor.ncl");
        std::fs::write(
            &generated,
            r#"{
                version = 6,
                tools = {
                    "t" = {
                        kind = "executable",
                        name = "t",
                        command = ["true"],
                        inputs = { "args" = { kind = "string_list", required = true } },
                    },
                },
            }"#,
        )
        .expect("write generated document");
        std::fs::write(
            &user,
            r#"{
                version = 6,
                workflows = [
                    {
                        name = "default",
                        steps = [
                            {
                                id = "s1",
                                tool = "t",
                                inputs = { "args" = "[\"--flag\",\"value\"]" },
                            },
                        ],
                    },
                ],
            }"#,
        )
        .expect("write user document");

        let doc =
            merge_document_sources(&[ConfigSource::generated(generated), ConfigSource::user(user)])
                .expect("a split v6 setup must migrate the list binding after merge");
        assert_eq!(
            doc.workflows.value()[0].steps.value()[0].inputs.value().get("args"),
            Some(&crate::config::InputBinding::Vec(vec![
                "--flag".to_string(),
                "value".to_string()
            ])),
            "string_list binding declared in another document must become an array"
        );
    }

    #[test]
    fn v6_to_v7_migration_rejects_option_args() {
        let source = r#"{
            version = 6,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    inputs = { "option_args" = { kind = "string", required = false } },
                },
            },
            workflows = [
                {
                    name = "default",
                    steps = [
                        {
                            id = "s1",
                            tool = "t",
                            inputs = { "option_args" = "--foo" },
                        },
                    ],
                },
            ],
        }"#;
        let err = decode_document(source.as_bytes()).expect_err("option_args must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("option_args"), "error must name option_args: {msg}");
        assert!(msg.contains("trailing_args"), "error must name trailing_args: {msg}");
    }

    #[test]
    fn v6_to_v7_migration_preserves_instance_key_bytes_for_list_input() {
        let v6_source = r#"{
            version = 6,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["echo"],
                    inputs = { "args" = { kind = "string_list", required = true } },
                },
            },
            workflows = [
                {
                    name = "default",
                    steps = [
                        {
                            id = "s1",
                            tool = "t",
                            inputs = { "args" = "[\"--flag\",\"value\"]" },
                        },
                    ],
                },
            ],
        }"#;
        let migrated = decode_document(v6_source.as_bytes()).expect("v6 doc must migrate");
        let step = &migrated.workflows.value()[0].steps.value()[0];
        let tool = migrated.tools.value().get(&step.tool).expect("tool");
        let binding = step.inputs.value().get("args").expect("args");
        assert!(
            matches!(binding, crate::config::InputBinding::Vec(_)),
            "migration should convert list-kind binding to array"
        );

        // Canonical normalized form is identical (R72).
        let normalized = crate::instance_key::input_binding_to_string(binding);
        assert_eq!(normalized, r#"["--flag","value"]"#);

        // The merged input bindings used for instance-key material are identical.
        let old_inputs = std::collections::BTreeMap::from([(
            "args".to_string(),
            crate::config::InputBinding::String(r#"["--flag","value"]"#.to_string()),
        )]);
        let new_inputs = step.inputs.clone();
        let old_merged = crate::instance_key::merge_step_input_bindings(&old_inputs, tool);
        let new_merged = crate::instance_key::merge_step_input_bindings(new_inputs.value(), tool);
        assert_eq!(old_merged, new_merged, "instance-key input material must be unchanged");
    }

    /// P1: a v6 list-kind `default_input` encoded as a JSON string must be
    /// migrated to an array binding (same kind-driven rule as step inputs).
    #[test]
    fn v6_to_v7_migration_converts_list_kind_default_input_string() {
        let source = r#"{
            version = 6,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    inputs = { "args" = { kind = "string_list", required = false } },
                    default_inputs = { "args" = "[\"--flag\",\"value\"]" },
                },
            },
            workflows = [
                {
                    name = "default",
                    steps = [ { id = "s1", tool = "t" } ],
                },
            ],
        }"#;
        let doc = decode_document(source.as_bytes()).expect("v6 default_input must migrate");
        let tool = doc.tools.value().get("t").expect("tool");
        assert_eq!(
            tool.default_inputs.value().get("args"),
            Some(&crate::config::InputBinding::Vec(vec![
                "--flag".to_string(),
                "value".to_string()
            ])),
            "list-kind default_input string must become an array"
        );
    }

    /// P1/R73: `option_args` in tool `default_inputs` is refused with guidance.
    #[test]
    fn v6_to_v7_migration_rejects_option_args_in_default_inputs() {
        let source = r#"{
            version = 6,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    inputs = { "option_args" = { kind = "string", required = false } },
                    default_inputs = { "option_args" = "--foo" },
                },
            },
            workflows = [
                {
                    name = "default",
                    steps = [ { id = "s1", tool = "t" } ],
                },
            ],
        }"#;
        let err = decode_document(source.as_bytes())
            .expect_err("option_args default_input must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("option_args"), "error must name option_args: {msg}");
        assert!(msg.contains("trailing_args"), "error must name trailing_args: {msg}");
        assert!(msg.contains("default_inputs"), "error must name default_inputs: {msg}");
    }

    /// P2/R71: a malformed JSON string for a list-kind binding is a migration
    /// error naming workflow/step/input and the offending text.
    #[test]
    fn v6_to_v7_migration_rejects_malformed_list_kind_binding() {
        let source = r#"{
            version = 6,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    inputs = { "args" = { kind = "string_list", required = true } },
                },
            },
            workflows = [
                {
                    name = "default",
                    steps = [
                        {
                            id = "s1",
                            tool = "t",
                            inputs = { "args" = "not-json" },
                        },
                    ],
                },
            ],
        }"#;
        let err = decode_document(source.as_bytes())
            .expect_err("malformed list-kind binding must fail migration");
        let msg = err.to_string();
        assert!(msg.contains("default"), "error must name workflow: {msg}");
        assert!(msg.contains("s1"), "error must name step: {msg}");
        assert!(msg.contains("args"), "error must name input: {msg}");
        assert!(msg.contains("not-json"), "error must include offending text: {msg}");
        assert!(msg.contains("string_list"), "error must name declared kind: {msg}");
    }

    /// v9 carries the step-output policy: stated fields win, an absent group
    /// keeps the defaults, and `null` retention means "never expire".
    #[test]
    fn v9_step_output_policy_resolves_stated_and_absent_fields() {
        let stated = r"{
            version = 9,
            runtime = { step_output = { save = false, retention_seconds = null } },
        }";
        let doc = decode_document(stated.as_bytes()).expect("v9 step-output document must load");
        assert!(
            !*doc.runtime.value().conductor.step_outputs.enabled.value(),
            "a stated save switch wins"
        );
        assert_eq!(
            *doc.runtime.value().conductor.step_outputs.retention_seconds.value(),
            None,
            "null retention means never expire"
        );

        let absent = decode_document(br"{ version = 9 }").expect("bare v9 document must load");
        assert_eq!(
            absent.runtime.value().conductor.step_outputs,
            crate::config::StepOutputPolicy::default(),
            "an absent group keeps the documented defaults"
        );

        let partial = r"{
            version = 9,
            runtime = { step_output = { save = false } },
        }";
        let doc = decode_document(partial.as_bytes()).expect("partial group must load");
        assert!(!*doc.runtime.value().conductor.step_outputs.enabled.value());
        assert_eq!(
            *doc.runtime.value().conductor.step_outputs.retention_seconds.value(),
            crate::defaults::default_step_output_retention_seconds(),
            "an absent retention field keeps the default"
        );
    }

    /// The v9 contract refuses a retention that is negative or fractional: the
    /// Rust side stores whole unsigned seconds, so a value it cannot represent
    /// must fail at the schema instead of being truncated or wrapped.
    #[test]
    fn v9_step_output_retention_must_be_a_whole_non_negative_number() {
        for (case, source) in [
            (
                "negative",
                r"{ version = 9, runtime = { step_output = { retention_seconds = -1 } } }",
            ),
            (
                "fractional",
                r"{ version = 9, runtime = { step_output = { retention_seconds = 1.5 } } }",
            ),
        ] {
            let err = decode_document(source.as_bytes())
                .expect_err("an unrepresentable retention must be rejected");
            let msg = err.to_string();
            assert!(
                msg.contains("retention_seconds"),
                "{case}: the error must name the field: {msg}"
            );
        }
    }

    /// A v8 document migrates to v9 with the policy group absent (defaults
    /// apply), and a v9 policy does not survive a downgrade to v8.
    #[test]
    fn v8_v9_migration_carries_the_step_output_policy_one_way() {
        let upgraded: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r"{ version = 8 }",
                9,
                "configuration document",
            )
            .expect("v8 must migrate to v9");
        assert_eq!(upgraded["version"].as_f64(), Some(9.0));
        assert!(
            upgraded["runtime"].get("step_output").is_none(),
            "the upgrade leaves the group absent so the defaults apply: {upgraded}"
        );

        let downgraded: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r"{ version = 9, runtime = { step_output = { save = false } } }",
                8,
                "configuration document",
            )
            .expect("v9 must migrate down to v8");
        assert_eq!(downgraded["version"].as_f64(), Some(8.0));
        assert!(
            downgraded["runtime"].get("step_output").is_none(),
            "v8 cannot express the policy, so the hop drops it: {downgraded}"
        );
    }

    /// Every adjacent hop preserves a minimal document's omission in both
    /// directions: no fields are injected when the source states only `version`.
    ///
    /// Known non-preserving cases are pinned explicitly as evidence.
    #[test]
    fn adjacent_hop_migrations_preserve_minimal_document_omission() {
        let mut unexpected: Vec<String> = Vec::new();
        for version in 1u32..=16 {
            let next = version + 1;
            let up: serde_json::Value =
                crate::config::nickel_io::migrate_document_source_to_version(
                    &format!("{{ version = {version} }}"),
                    next,
                    "configuration document",
                )
                .unwrap_or_else(|e| panic!("v{version} -> v{next} minimal doc must migrate: {e}"));
            let down: serde_json::Value =
                crate::config::nickel_io::migrate_document_source_to_version(
                    &format!("{{ version = {next} }}"),
                    version,
                    "configuration document",
                )
                .unwrap_or_else(|e| panic!("v{next} -> v{version} minimal doc must migrate: {e}"));

            let (expected_up, expected_down): (serde_json::Value, serde_json::Value) =
                match (version, next) {
                    // v1<->v2 normalizes to an explicit minimal structure.
                    (1, 2) => (
                        serde_json::json!({
                            "version": 2.0,
                            "external_data": {},
                            "runtime": {},
                            "tools": {},
                            "workflows": []
                        }),
                        serde_json::json!({
                            "version": 1.0,
                            "external_data": {},
                            "impure_timestamps": {},
                            "runtime": {},
                            "state_pointer": null,
                            "tool_configs": {},
                            "tools": {},
                            "workflows": {}
                        }),
                    ),
                    // v2<->v3 retains an empty tools map for a minimal document.
                    (2, 3) => (
                        serde_json::json!({ "version": 3.0, "tools": {} }),
                        serde_json::json!({ "version": 2.0, "tools": {} }),
                    ),
                    _ => (
                        serde_json::json!({ "version": f64::from(next) }),
                        serde_json::json!({ "version": f64::from(version) }),
                    ),
                };

            if up != expected_up {
                unexpected.push(format!("v{version}->v{next} up: {up} (expected {expected_up})"));
            }
            if down != expected_down {
                unexpected
                    .push(format!("v{next}->v{version} down: {down} (expected {expected_down})"));
            }
        }
        assert!(
            unexpected.is_empty(),
            "unexpected minimal-document migration shape changes (update known-exception list with evidence if intentional):\n{}",
            unexpected.join("\n")
        );
    }

    /// v9 → v10 rewrites the ambiguous last-dot step-output references in the
    /// template-parsed fields only: tool command argv, tool `default_inputs`,
    /// and workflow step `inputs`. The selector is split off before the last
    /// dot, so a dotted selector member survives, and an escaped `\${` stays
    /// literal text.
    #[test]
    fn v9_v10_migration_rewrites_step_output_references() {
        let source = r#"{
            version = 9,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = [
                        "tool",
                        "${step_output.2.1/ffmpeg/media/transcode.primary:zip(track.en.vtt)}",
                        "\\${step_output.literal.out}",
                        "plain",
                        "${inputs.flag ? step_output.q.r | ''}",
                        "${step_output.s.t ? x | y}",
                        "${context.os == \"macos\" ? step_output.u.v : ''}",
                        "${context.os == \"step_output.a.b\" ? x : y}",
                        "${context.os == \"x ${step_output.a.b}\" ? y : z}",
                    ],
                    default_inputs = {
                        "one" = "${step_output.a.b} and ${step_output.c.d}",
                        "many" = ["${step_output.e.f}", "literal"],
                    },
                    env_vars = { "KEEP" = "${step_output.not.a_template}" },
                },
            },
            workflows = [
                {
                    name = "w",
                    steps = [
                        { id = "s", tool = "t", inputs = { "x" = "${step_output.g.h:file(member)}" } },
                    ],
                },
            ],
        }"#;
        let migrated: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                source,
                10,
                "configuration document",
            )
            .expect("a v9 document must migrate to v10");
        assert_eq!(migrated["version"].as_f64(), Some(10.0));
        let command = &migrated["tools"]["t"]["command"];
        assert_eq!(command[0], "tool", "plain argv entries are untouched");
        assert_eq!(
            command[1],
            "${step_output[\"2.1/ffmpeg/media/transcode\"][\"primary\"]:zip(track.en.vtt)}",
            "the last dot splits id and output, the selector stays attached"
        );
        assert_eq!(
            command[2], "\\${step_output.literal.out}",
            "an escaped reference is literal text and keeps its content"
        );
        assert_eq!(
            command[4], "${inputs.flag ? step_output[\"q\"][\"r\"] | ''}",
            "a bare reference in a ternary branch is wrapped by the resolver and must be rewritten"
        );
        assert_eq!(
            command[5], "${step_output[\"s\"][\"t\"] ? x | y}",
            "a guard reference must stop at the `?`, not swallow the branches"
        );
        assert_eq!(
            command[6], "${context.os == \"macos\" ? step_output[\"u\"][\"v\"] : ''}",
            "a branch of a platform conditional is rewritten too"
        );
        assert_eq!(
            command[7], "${context.os == \"step_output.a.b\" ? x : y}",
            "a comparison literal that looks like a reference is quoted text and stays untouched"
        );
        assert_eq!(
            command[8], "${context.os == \"x ${step_output.a.b}\" ? y : z}",
            "a `${{` nested in a quoted literal is text: the split follows quote context, so the \
             literal keeps its content and its quotes stay balanced"
        );
        assert_eq!(
            migrated["tools"]["t"]["default_inputs"]["one"],
            "${step_output[\"a\"][\"b\"]} and ${step_output[\"c\"][\"d\"]}"
        );
        assert_eq!(
            migrated["tools"]["t"]["default_inputs"]["many"][0],
            "${step_output[\"e\"][\"f\"]}"
        );
        assert_eq!(
            migrated["workflows"][0]["steps"][0]["inputs"]["x"],
            "${step_output[\"g\"][\"h\"]:file(member)}"
        );
        assert_eq!(
            migrated["tools"]["t"]["env_vars"]["KEEP"], "${step_output.not.a_template}",
            "a field Rust never parses as a template is not rewritten"
        );
    }

    /// The early boundary walk visits every template-parsed field: a
    /// document that decodes but carries a malformed template is reported by
    /// `validate_template_syntax` with its field location, and a malformed
    /// command also fails `decode_document` outright.
    #[test]
    fn v10_boundary_walk_reports_a_malformed_template_per_field() {
        use crate::config::{InputBinding, ToolKindSpec};

        let source = r#"{
            version = 10,
            tools = { t = { kind = "executable", name = "t", command = ["echo", "ok"], default_inputs = { one = "ok", many = ["ok"] } } },
            workflows = [{ name = "w", steps = [{ id = "s", tool = "t", inputs = { x = "ok", y = ["ok"] } }] }],
        }"#;
        let base = || decode_document(source.as_bytes()).expect("the baseline document must load");
        let bad = "${inputs.x ? step_output.a.b | ''}";

        let mut doc = base();
        if let Some(tool) = doc.tools.value_mut().get_mut("t")
            && let ToolKindSpec::Executable { command, .. } = &mut tool.kind
        {
            command[1] = bad.to_string();
        }
        let error = doc.validate_template_syntax().expect_err("a malformed command must fail");
        assert!(
            error.to_string().contains("tool 't' command part 1"),
            "error must name the command part: {error}"
        );

        let mut doc = base();
        if let Some(tool) = doc.tools.value_mut().get_mut("t") {
            tool.default_inputs
                .value_mut()
                .insert("one".to_string(), InputBinding::String(bad.to_string()));
        }
        let error =
            doc.validate_template_syntax().expect_err("a malformed default input must fail");
        assert!(
            error.to_string().contains("tool 't' default input 'one'"),
            "error must name the default input: {error}"
        );

        let mut doc = base();
        if let Some(tool) = doc.tools.value_mut().get_mut("t") {
            tool.default_inputs.value_mut().insert(
                "many".to_string(),
                InputBinding::Vec(vec!["ok".to_string(), bad.to_string()]),
            );
        }
        let error =
            doc.validate_template_syntax().expect_err("a malformed default input list must fail");
        assert!(
            error.to_string().contains("tool 't' default input 'many[1]'"),
            "error must name the default input element: {error}"
        );

        let mut doc = base();
        if let Some(step) = doc
            .workflows
            .value_mut()
            .first_mut()
            .and_then(|workflow| workflow.steps.value_mut().first_mut())
        {
            step.inputs
                .value_mut()
                .insert("y".to_string(), InputBinding::Vec(vec![bad.to_string()]));
        }
        let error = doc.validate_template_syntax().expect_err("a malformed step input must fail");
        assert!(
            error.to_string().contains("workflow 'w' step 's' input 'y[0]'"),
            "error must name the step input: {error}"
        );

        let malformed_command = r#"{ version = 10, tools = { t = { kind = "executable", name = "t", command = ["echo", "${*inputs.x ? step_output.a.b | ''}"] } } }"#;
        decode_document(malformed_command.as_bytes())
            .expect_err("a malformed command must fail decode_document");
    }

    /// The v10 contract rejects a persisted dotted reference; only the v9 → v10
    /// hop may produce bracket syntax.
    #[test]
    fn v10_rejects_a_dotted_step_output_reference() {
        let source = r#"{
            version = 10,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["tool", "${step_output.a.b}"],
                },
            },
        }"#;
        let err = decode_document(source.as_bytes())
            .expect_err("the v10 contract must reject the removed dotted form");
        assert!(err.to_string().contains("bracket"), "the error must name the bracket form: {err}");
    }

    /// The bracket syntax has no escape mechanism, so the persisted contract
    /// rejects a key that tries to escape its quote.
    ///
    /// This is the document-side half of the plan-build refusal in
    /// `VariantProducer::to_binding`: a reference whose key needed an escape
    /// cannot round-trip through a document, so mediapm refuses to emit one
    /// instead of letting the run fail after a successful sync.
    #[test]
    fn v10_contract_rejects_an_escaped_bracket_key() {
        let source = r#"{ version = 10, tools = { t = { kind = "executable", name = "t", command = ["${step_output[\"a\\\"]b\"][\"c\"]}"] } } }"#;
        decode_document(source.as_bytes())
            .expect_err("a bracket key ends at its closing quote, with no escapes");
    }

    /// A bracket key ends at its first quote and the next character must be
    /// `]`, so a quote inside the key is rejected instead of being read as
    /// part of a two-character `"]` terminator.
    ///
    /// Both Rust parsers already refuse it; the contract now agrees, so a
    /// document cannot carry a key that would resolve differently at run
    /// time.
    ///
    /// The second case is the discriminating one: one malformed key leaves an
    /// odd quote count, which the brace scan already rejects as unclosed, so
    /// a case that only the first-quote rule catches needs two. Under the old
    /// two-character scan `${step_output["a"b"]["c"d"]:zip(x)}` read `a"b` and
    /// `c"d` as the names and `:zip(x)` as a selector, and the contract
    /// accepted it; the first-quote rule rejects it.
    #[test]
    fn v10_contract_rejects_a_quote_inside_a_bracket_key() {
        let one_key = r#"{ version = 10, tools = { t = { kind = "executable", name = "t", command = ["${step_output[\"a\"b\"][\"c\"]}"] } } }"#;
        let two_keys_with_selector = r#"{ version = 10, tools = { t = { kind = "executable", name = "t", command = ["${step_output[\"a\"b\"][\"c\"d\"]:zip(x)}"] } } }"#;
        for source in [one_key, two_keys_with_selector] {
            decode_document(source.as_bytes())
                .expect_err("a bracket key ends at its closing quote");
        }
    }

    /// Literal text outside `${...}` is not a template expression: quotes and
    /// a `step_output.` substring there must not be interpreted.
    #[test]
    fn v10_contract_accepts_literal_text_outside_expressions() {
        let source = r#"{ version = 10, tools = { t = { kind = "executable", name = "t", command = ["He said \"hi", "step_output.txt", "${context.os == \"macos\" ? x : y}", "${context.os == \"step_output.a\" ? x : y}", "${step_output[\"a\"][\"b\"]:file(step_output.txt)}"] } } }"#;
        decode_document(source.as_bytes()).expect("literal text is not a template expression");
    }

    /// The v10 contract validates the reference shape it can see without
    /// resolving anything: a `step_output` bracket form needs both names and
    /// an expression must name a known reference root.
    #[test]
    fn v10_contract_rejects_incomplete_step_output_and_unknown_roots() {
        for template in ["${step_output[\"a\"]}", "${bogus.ref}"] {
            let source = format!(
                r#"{{ version = 10, tools = {{ t = {{ kind = "executable", name = "t", command = ["{template}"] }} }} }}"#
            );
            decode_document(source.as_bytes())
                .expect_err("the v10 contract must reject the expression");
        }
    }

    /// A bracket reference survives the downgrade as literal text (v9 accepts
    /// any string), and migrating a v9 document that already holds bracket
    /// syntax up to v10 is the identity: the rewrite never touches it.
    #[test]
    fn v10_v9_downgrade_keeps_bracket_references_and_up_again_is_identity() {
        let source = r#"{
            version = 10,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["tool", "${step_output[\"a\"][\"b\"]}"],
                },
            },
        }"#;
        let downgraded: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                source,
                9,
                "configuration document",
            )
            .expect("a v10 document must migrate down to v9");
        assert_eq!(downgraded["version"].as_f64(), Some(9.0));
        let reference = "${step_output[\"a\"][\"b\"]}";
        assert_eq!(
            downgraded["tools"]["t"]["command"][1], reference,
            "the downgrade keeps content v9 can carry as text"
        );
        // The downgraded value is JSON, and a JSON record is not Nickel
        // (`{"k": v}` annotates a field instead of assigning it), so the
        // up-direction runs on an equivalent Nickel source.
        let up_again: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{
                    version = 9,
                    tools = {
                        "t" = {
                            kind = "executable",
                            name = "t",
                            command = ["tool", "${step_output[\"a\"][\"b\"]}"],
                        },
                    },
                }"#,
                10,
                "configuration document",
            )
            .expect("a v9 document with bracket syntax must migrate to v10");
        assert_eq!(
            up_again["tools"]["t"]["command"][1], reference,
            "an already-bracket reference is left as it is"
        );
    }

    /// v10 spells an output-capture `save` as a string; v11 takes a boolean
    /// or `"full"`. The walk covers all three capture sites and leaves the
    /// `runtime.step_output` and external-data `save` fields alone.
    #[test]
    fn v10_v11_migration_rewrites_every_output_capture_site() {
        let source = r#"{
            version = 10,
            tools = {
                "b" = {
                    kind = "builtin",
                    name = "b",
                    builtin_id = "echo@v1",
                    outputs = { "o" = { name = "o", capture = "stdout", save = "false" } },
                },
                "e" = {
                    kind = "executable",
                    name = "e",
                    command = ["true"],
                    outputs = {
                        "kept" = { name = "kept", capture = "stdout", save = "true" },
                        "full" = { name = "full", capture = "stdout", save = "full" },
                        "absent" = { name = "absent", capture = "stdout" },
                    },
                },
            },
            workflows = [
                {
                    name = "w",
                    steps = [
                        {
                            id = "s",
                            tool = "e",
                            outputs = { "o" = { name = "o", capture = "stdout", save = "true" } },
                        },
                    ],
                },
            ],
            external_data = { "key" = { save = "full" } },
            runtime = { step_output = { save = false } },
        }"#;
        let migrated: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                source,
                11,
                "configuration document",
            )
            .expect("a v10 document must migrate to v11");
        assert_eq!(migrated["version"].as_f64(), Some(11.0));
        assert_eq!(
            migrated["tools"]["b"]["outputs"]["o"]["save"],
            serde_json::json!(false),
            "a builtin tool output rewrites its legacy string"
        );
        assert_eq!(
            migrated["tools"]["e"]["outputs"]["kept"]["save"],
            serde_json::json!(true),
            "an executable tool output rewrites its legacy string"
        );
        assert_eq!(
            migrated["tools"]["e"]["outputs"]["full"]["save"],
            serde_json::json!("full"),
            "full is already the v11 spelling"
        );
        assert!(
            migrated["tools"]["e"]["outputs"]["absent"].get("save").is_none(),
            "an absent save stays absent: {migrated}"
        );
        assert_eq!(
            migrated["workflows"][0]["steps"][0]["outputs"]["o"]["save"],
            serde_json::json!(true),
            "a workflow step output rewrites its legacy string"
        );
        assert_eq!(
            migrated["external_data"]["key"]["save"],
            serde_json::json!("full"),
            "external-data save keeps its own contract"
        );
        assert_eq!(
            migrated["runtime"]["step_output"]["save"],
            serde_json::json!(false),
            "runtime.step_output.save is already a boolean and is untouched"
        );
    }

    /// The downgrade restores the string spelling, and the result passes the
    /// v10 contract (`migrate_document_source_to_version` validates the
    /// target version).
    #[test]
    fn v11_v10_migration_restores_strings_for_the_v10_contract() {
        let source = r#"{
            version = 11,
            tools = {
                "e" = {
                    kind = "executable",
                    name = "e",
                    command = ["true"],
                    outputs = {
                        "no" = { name = "no", capture = "stdout", save = false },
                        "yes" = { name = "yes", capture = "stdout", save = true },
                        "full" = { name = "full", capture = "stdout", save = "full" },
                    },
                },
                "b" = {
                    kind = "builtin",
                    name = "b",
                    builtin_id = "echo@v1",
                    outputs = { "x" = { name = "x", capture = "stdout", save = true } },
                },
            },
            workflows = [
                {
                    name = "w",
                    steps = [
                        {
                            id = "s",
                            tool = "e",
                            outputs = { "o" = { name = "o", capture = "stdout", save = false } },
                        },
                    ],
                },
            ],
        }"#;
        let downgraded: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                source,
                10,
                "configuration document",
            )
            .expect("a v11 document must migrate to v10 and satisfy its contract");
        assert_eq!(downgraded["version"].as_f64(), Some(10.0));
        assert_eq!(downgraded["tools"]["e"]["outputs"]["no"]["save"], "false");
        assert_eq!(downgraded["tools"]["e"]["outputs"]["yes"]["save"], "true");
        assert_eq!(downgraded["tools"]["e"]["outputs"]["full"]["save"], "full");
        assert_eq!(downgraded["tools"]["b"]["outputs"]["x"]["save"], "true");
        assert_eq!(downgraded["workflows"][0]["steps"][0]["outputs"]["o"]["save"], "false");
    }

    /// A v11 document spelling a legacy save string (or any other non-boolean
    /// word) is rejected by the v11 contract instead of being reinterpreted.
    #[test]
    fn v11_rejects_every_legacy_save_word() {
        for legacy in ["false", "true", "auto"] {
            let source = format!(
                r#"{{
                    version = 11,
                    workflows = [
                        {{
                            name = "w",
                            steps = [
                                {{
                                    id = "s",
                                    tool = "t",
                                    outputs = {{
                                        "o" = {{ name = "o", capture = "stdout", save = "{legacy}" }},
                                    }},
                                }},
                            ],
                        }},
                    ],
                }}"#
            );
            let error = crate::config::nickel_io::migrate_document_source_to_version::<
                serde_json::Value,
            >(&source, 11, "configuration document")
            .expect_err("the v11 contract must reject a legacy save word");
            let message = error.to_string();
            assert!(
                message.contains("save") || message.contains(legacy),
                "the error must point at the rejected value: {message}"
            );
        }
    }

    /// A v11 runtime migrates to the latest runtime groups with its values intact, and
    /// the downgrade restores the v11 spelling.
    ///
    /// The fixture states every moved field, including a verify strategy list
    /// whose numeric knobs only mean something when named, so a migration
    /// that dropped or reshuffled a value fails here.
    #[test]
    fn v11_runtime_migrates_to_latest_groups_preserving_values() {
        let source = r#"{
            version = 11,
            runtime = {
                platform_inherited_env_vars = { macos = ["PATH"] },
                payload_staging = "hard_link",
                step_output = { save = false, retention_seconds = null },
                verify_on_read = ["always", "sample", "stale"],
                verify_on_read_sample_denominator = 7,
                verify_on_read_stale_timeout_secs = 42,
                instance_key_secret = { use_secret = false },
            },
        }"#;
        let doc = decode_document(source.as_bytes()).expect("the v11 runtime must migrate");
        assert_eq!(
            *doc.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
            crate::config::PayloadStaging::HardLink
        );
        assert_eq!(
            doc.runtime
                .value()
                .conductor
                .environment
                .platform_inherited_env_vars
                .value()
                .macos
                .value(),
            &vec!["PATH".to_string()],
            "the flat env-var alias moves under conductor.environment"
        );
        assert!(
            !*doc.runtime.value().conductor.step_outputs.enabled.value(),
            "the renamed policy keeps its fields"
        );
        assert_eq!(*doc.runtime.value().conductor.step_outputs.retention_seconds.value(), None);
        assert_eq!(
            *doc.runtime.value().cas.verify_on_read.value(),
            crate::config::VerifyOnReadConfig {
                always: mediapm_utils::value::Resolved::Explicit(true),
                modified: mediapm_utils::value::Resolved::Explicit(false),
                sample: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::SampleVerifyConfig { denominator: 7 },
                )),
                stale: mediapm_utils::value::Resolved::Explicit(Some(
                    crate::config::StaleVerifyConfig { timeout_seconds: 42 },
                )),
            },
            "the strategy list and its knobs become the strategy object"
        );
        assert!(
            !*doc.runtime.value().conductor.instance_key_secret.use_secret.value(),
            "the secret policy is unchanged"
        );
        assert!(
            *doc.runtime.value().conductor.instance_key_secret.require_generated_format.value(),
            "an unstated secret-policy field keeps its default"
        );

        let encoded = encode_document(doc).expect("the migrated document encodes");
        let text = String::from_utf8(encoded).expect("encoded document is UTF-8");
        let down =
            crate::config::nickel_io::migrate_document_source_to_version::<serde_json::Value>(
                &text,
                11,
                "configuration document",
            )
            .expect("the latest document downgrades to v11");
        let runtime = &down["runtime"];
        assert_eq!(runtime["payload_staging"], "hard_link");
        assert_eq!(runtime["step_output"]["save"], false);
        assert_eq!(runtime["step_output"]["retention_seconds"], serde_json::Value::Null);
        assert_eq!(runtime["verify_on_read"], serde_json::json!(["always", "sample", "stale"]));
        assert_eq!(runtime["verify_on_read_sample_denominator"], 7.0);
        assert_eq!(runtime["verify_on_read_stale_timeout_secs"], 42.0);
        assert_eq!(
            runtime["environment"]["platform_inherited_env_vars"]["macos"],
            serde_json::json!(["PATH"])
        );
        assert_eq!(runtime["instance_key_secret"]["use_secret"], false);
    }

    /// v11<->v12 verify-on-read knob presence carries across the list/object reshape.
    #[test]
    fn v11_v12_round_trip_preserves_verify_on_read_knob_presence() {
        let source = r#"{
            version = 11,
            runtime = {
                verify_on_read = ["always", "sample", "stale"],
            },
        }"#;
        let up = crate::config::nickel_io::migrate_document_source_to_version::<serde_json::Value>(
            source,
            12,
            "configuration document",
        )
        .expect("v11 migrates up");
        assert_eq!(up["runtime"]["cas"]["verify_on_read"]["sample"], true);
        assert_eq!(up["runtime"]["cas"]["verify_on_read"]["stale"], true);

        let down =
            crate::config::nickel_io::migrate_document_source_to_version::<serde_json::Value>(
                r"{
                version = 12,
                runtime = {
                    cas = {
                        verify_on_read = {
                            always = true,
                            modified = false,
                            sample = true,
                            stale = true,
                        },
                    },
                },
            }",
                11,
                "configuration document",
            )
            .expect("v12 migrates down");
        assert_eq!(
            down["runtime"]["verify_on_read"],
            serde_json::json!(["always", "sample", "stale"])
        );
        assert!(
            down["runtime"].get("verify_on_read_sample_denominator").is_none(),
            "unstated denominator must not be injected: {down}"
        );
        assert!(
            down["runtime"].get("verify_on_read_stale_timeout_secs").is_none(),
            "unstated stale timeout must not be injected: {down}"
        );

        // Explicit knobs are preserved.
        let with_knobs = r#"{
            version = 11,
            runtime = {
                verify_on_read = ["sample"],
                verify_on_read_sample_denominator = 7,
            },
        }"#;
        let up_knobs = crate::config::nickel_io::migrate_document_source_to_version::<
            serde_json::Value,
        >(with_knobs, 12, "configuration document")
        .expect("v11 migrates up");
        assert_eq!(up_knobs["runtime"]["cas"]["verify_on_read"]["sample"]["denominator"], 7.0);
        assert_eq!(up_knobs["runtime"]["cas"]["verify_on_read"]["stale"], false);
        let down_knobs =
            crate::config::nickel_io::migrate_document_source_to_version::<serde_json::Value>(
                r"{
                version = 12,
                runtime = {
                    cas = {
                        verify_on_read = {
                            always = false,
                            modified = false,
                            sample = { denominator = 7 },
                            stale = false,
                        },
                    },
                },
            }",
                11,
                "configuration document",
            )
            .expect("v12 migrates down");
        assert_eq!(down_knobs["runtime"]["verify_on_read_sample_denominator"], 7.0);
        assert!(
            down_knobs["runtime"].get("verify_on_read_stale_timeout_secs").is_none(),
            "unstated stale timeout must stay absent: {down_knobs}"
        );
    }

    /// The v13 contract refuses unknown fields inside every runtime group.
    #[test]
    fn v13_rejects_unknown_runtime_group_fields() {
        for group in ["conductor", "paths", "lifecycle", "cas"] {
            let source =
                format!(r"{{ version = 13, runtime = {{ {group} = {{ bogus_field = 1 }} }} }}");
            let error = migrate_document_source_to_version::<serde_json::Value>(
                &source,
                13,
                "configuration document",
            )
            .expect_err("an unknown group field must be rejected")
            .to_string();
            assert!(
                error.contains("bogus_field"),
                "the {group} group must reject an unknown field by name: {error}"
            );
        }
    }

    /// Every v11 save mode reaches the v1 contract in its v1 spelling, and a v1
    /// document carrying each mode still migrates all the way back up.
    ///
    /// The up-hop is not content-preserving: v1 declares tool outputs as
    /// persistence-only and the v1 → v2 migration rebuilds them from names, so
    /// the returned document keeps no `save`. That is pre-existing behaviour
    /// of the ladder, and what this test pins is that every mode is
    /// representable at both ends.
    #[test]
    fn v11_down_chain_to_v1_keeps_every_save_mode_and_back_again_loads() {
        for (save, v1_expected) in [
            ("false", serde_json::json!(false)),
            ("true", serde_json::json!(true)),
            ("\"full\"", serde_json::json!("full")),
        ] {
            let source = format!(
                r#"{{
                    version = 11,
                    workflows = [
                        {{
                            name = "w",
                            steps = [
                                {{
                                    id = "s",
                                    tool = "t",
                                    outputs = {{
                                        "stdout" = {{ name = "stdout", capture = "stdout", save = {save} }},
                                    }},
                                }},
                            ],
                        }},
                    ],
                }}"#
            );
            let v1_doc: serde_json::Value =
                crate::config::nickel_io::migrate_document_source_to_version(
                    &source,
                    1,
                    "configuration document",
                )
                .expect("every v11 save mode must reach v1");
            assert_eq!(
                v1_doc["workflows"]["w"]["steps"][0]["outputs"]["stdout"]["save"], v1_expected,
                "v1 spells the mode as {v1_expected}"
            );

            let v1_source = format!(
                r#"{{
                    version = 1,
                    workflows = {{
                        "w" = {{
                            name = "w",
                            steps = [
                                {{
                                    id = "s",
                                    tool = "t",
                                    outputs = {{ "stdout" = {{ save = {v1_expected} }} }},
                                }},
                            ],
                        }},
                    }},
                }}"#
            );
            let back: serde_json::Value =
                crate::config::nickel_io::migrate_document_source_to_version(
                    &v1_source,
                    11,
                    "configuration document",
                )
                .expect("a v1 document must migrate back to v11");
            assert_eq!(back["version"].as_f64(), Some(11.0));
            let returned = &back["workflows"][0]["steps"][0]["outputs"]["stdout"];
            assert_eq!(
                returned["capture"], "stdout",
                "v1 -> v2 rebuilds the capture from the output name"
            );
            assert_eq!(returned["name"], "stdout", "the output keeps its name");
            assert!(
                returned.get("save").is_none(),
                "v1 -> v2 rebuilds outputs from names, so the save mode is not carried: {back}"
            );
        }
    }

    #[test]
    fn v7_builtin_inputs_are_rejected_naming_registry() {
        let source = r#"{
            version = 7,
            tools = {
                "imp" = {
                    kind = "builtin",
                    name = "import",
                    builtin_id = "import@v1",
                    inputs = { "kind" = { kind = "string", required = false } },
                },
            },
            workflows = [],
        }"#;
        let err = decode_document(source.as_bytes()).expect_err("builtin inputs must be rejected");
        let msg = err.to_string();
        assert!(
            msg.to_ascii_lowercase().contains("registry"),
            "error must name the registry: {msg}"
        );
    }

    #[test]
    fn v7_builtin_default_inputs_are_rejected_naming_registry() {
        let source = r#"{
            version = 7,
            tools = {
                "imp" = {
                    kind = "builtin",
                    name = "import",
                    builtin_id = "import@v1",
                    default_inputs = { "kind" = "file" },
                },
            },
            workflows = [],
        }"#;
        let err = decode_document(source.as_bytes())
            .expect_err("builtin default_inputs must be rejected");
        let msg = err.to_string();
        assert!(
            msg.to_ascii_lowercase().contains("registry"),
            "error must name the registry: {msg}"
        );
    }

    #[test]
    fn import_builtin_kind_binding_validates_through_registry() {
        let source = r#"{
            version = 7,
            tools = {
                "imp" = {
                    kind = "builtin",
                    name = "import",
                    builtin_id = "import@v1",
                },
            },
            workflows = [
                {
                    name = "default",
                    steps = [
                        { id = "s1", tool = "imp", inputs = { "kind" = ["file"] } },
                    ],
                },
            ],
        }"#;
        let err =
            decode_document(source.as_bytes()).expect_err("array bound to import kind must fail");
        let msg = err.to_string();
        assert!(msg.contains("kind"), "error must name the input: {msg}");
        assert!(
            msg.contains("array") || msg.to_ascii_lowercase().contains("string_list"),
            "error must describe shape mismatch: {msg}"
        );
    }

    #[test]
    fn omitted_pure_defaults_from_builtin_registry() {
        let impure_doc = decode_document(
            br#"{
            version = 15,
            tools = {
                "imp" = { kind = "builtin", name = "fs", builtin_id = "fs@v1" },
            },
            workflows = [],
        }"#,
        )
        .expect("fs builtin doc should load");
        let impure = impure_doc.tools.value().get("imp").expect("fs tool");
        assert_eq!(
            *impure.runtime.value().pure.value(),
            None,
            "omitted pure override stays absent"
        );
        assert!(
            impure.effective_impure(),
            "omitted pure override on impure builtin must resolve impure"
        );
        let unified = impure_doc.to_unified();
        assert!(
            unified.tools.get("imp").expect("unified").is_impure,
            "unified impure builtin must be impure"
        );

        let pure_doc = decode_document(
            br#"{
            version = 15,
            tools = {
                "e" = { kind = "builtin", name = "echo", builtin_id = "echo@v1" },
            },
            workflows = [],
        }"#,
        )
        .expect("echo builtin doc should load");
        let pure = pure_doc.tools.value().get("e").expect("echo tool");
        assert_eq!(*pure.runtime.value().pure.value(), None, "omitted pure override stays absent");
        assert!(
            !pure.effective_impure(),
            "omitted pure override on pure builtin must resolve pure"
        );
        let unified = pure_doc.to_unified();
        assert!(
            !unified.tools.get("e").expect("unified").is_impure,
            "unified pure builtin must be pure"
        );
    }

    #[test]
    fn explicit_pure_true_overrides_impure_builtin_default() {
        let doc = decode_document(
            br#"{
            version = 15,
            tools = {
                "imp" = {
                    kind = "builtin",
                    name = "fs",
                    builtin_id = "fs@v1",
                    runtime = { pure = true },
                },
            },
            workflows = [],
        }"#,
        )
        .expect("explicit pure=true should load");
        let tool = doc.tools.value().get("imp").expect("tool");
        assert_eq!(*tool.runtime.value().pure.value(), Some(true));
        assert!(!tool.effective_impure(), "explicit pure=true wins over registry impurity");
        assert!(!doc.to_unified().tools.get("imp").expect("unified").is_impure);
    }

    #[test]
    fn explicit_pure_false_overrides_pure_builtin_default() {
        let doc = decode_document(
            br#"{
            version = 15,
            tools = {
                "e" = {
                    kind = "builtin",
                    name = "echo",
                    builtin_id = "echo@v1",
                    runtime = { pure = false },
                },
            },
            workflows = [],
        }"#,
        )
        .expect("explicit pure=false should load");
        let tool = doc.tools.value().get("e").expect("tool");
        assert_eq!(*tool.runtime.value().pure.value(), Some(false));
        assert!(tool.effective_impure(), "explicit pure=false wins over registry purity");
        assert!(doc.to_unified().tools.get("e").expect("unified").is_impure);
    }

    #[test]
    fn executable_omitted_pure_resolves_pure() {
        let doc = decode_document(
            br#"{
            version = 15,
            tools = {
                "t" = { kind = "executable", name = "t", command = ["true"] },
            },
            workflows = [],
        }"#,
        )
        .expect("executable doc should load");
        let tool = doc.tools.value().get("t").expect("tool");
        assert_eq!(*tool.runtime.value().pure.value(), None);
        assert!(!tool.effective_impure());
        assert!(!doc.to_unified().tools.get("t").expect("unified").is_impure);
    }

    #[test]
    fn v14_tool_runtime_impure_true_migrates_to_pure_false() {
        let doc = decode_document(
            br#"{
            version = 14,
            tools = {
                "imp" = {
                    kind = "builtin",
                    name = "fs",
                    builtin_id = "fs@v1",
                    runtime = { impure = true },
                },
            },
            workflows = [],
        }"#,
        )
        .expect("v14 impure=true should migrate");
        let tool = doc.tools.value().get("imp").expect("tool");
        assert_eq!(*tool.runtime.value().pure.value(), Some(false));
        assert!(tool.effective_impure());
    }

    #[test]
    fn v14_tool_runtime_impure_false_migrates_to_pure_true() {
        let doc = decode_document(
            br#"{
            version = 14,
            tools = {
                "imp" = {
                    kind = "builtin",
                    name = "fs",
                    builtin_id = "fs@v1",
                    runtime = { impure = false },
                },
            },
            workflows = [],
        }"#,
        )
        .expect("v14 impure=false should migrate");
        let tool = doc.tools.value().get("imp").expect("tool");
        assert_eq!(*tool.runtime.value().pure.value(), Some(true));
        assert!(!tool.effective_impure());
    }

    #[test]
    fn v14_tool_runtime_absent_impure_stays_absent() {
        let doc = decode_document(
            br#"{
            version = 14,
            tools = {
                "t" = { kind = "executable", name = "t", command = ["true"] },
            },
            workflows = [],
        }"#,
        )
        .expect("v14 omitted impure should migrate");
        let tool = doc.tools.value().get("t").expect("tool");
        assert_eq!(*tool.runtime.value().pure.value(), None);
        assert!(!tool.effective_impure());
    }

    #[test]
    fn v14_workflow_impure_is_dropped_on_migration() {
        let doc = decode_document(
            br#"{
            version = 14,
            tools = {},
            workflows = [
                {
                    name = "w",
                    impure = true,
                    steps = [],
                },
            ],
        }"#,
        )
        .expect("v14 workflow impure should migrate by dropping");
        assert_eq!(doc.workflows.value().len(), 1);
        assert_eq!(doc.workflows.value()[0].name, "w");
    }

    #[test]
    fn v15_rejects_workflow_impure_field() {
        let err = decode_document(
            br#"{
            version = 15,
            tools = {},
            workflows = [
                {
                    name = "w",
                    impure = true,
                    steps = [],
                },
            ],
        }"#,
        )
        .expect_err("v15 must reject workflow impure");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("impure") || msg.contains("extra field") || msg.contains("unexpected"),
            "error should mention rejected field: {msg}"
        );
    }

    #[test]
    fn v15_rejects_tool_runtime_impure_field() {
        let err = decode_document(
            br#"{
            version = 15,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    runtime = { impure = true },
                },
            },
            workflows = [],
        }"#,
        )
        .expect_err("v15 must reject runtime.impure");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("impure") || msg.contains("extra field") || msg.contains("unexpected"),
            "error should mention rejected field: {msg}"
        );
    }

    #[test]
    fn v14_to_latest_to_latest_roundtrip_preserves_runtime_pure() {
        let v14 = decode_document(
            br#"{
            version = 14,
            tools = {
                "impure_tool" = {
                    kind = "builtin",
                    name = "fs",
                    builtin_id = "fs@v1",
                    runtime = { impure = true },
                },
                "pure_tool" = {
                    kind = "builtin",
                    name = "fs",
                    builtin_id = "fs@v1",
                    runtime = { impure = false },
                },
                "inherited" = {
                    kind = "builtin",
                    name = "fs",
                    builtin_id = "fs@v1",
                },
            },
            workflows = [
                { name = "w", impure = true, steps = [] },
            ],
        }"#,
        )
        .expect("v14 doc should decode");

        let bytes = encode_document(v14).expect("encode");
        let decoded = decode_document(&bytes).expect("decode re-encoded");
        let impure_tool = decoded.tools.value().get("impure_tool").expect("impure_tool");
        let pure_tool = decoded.tools.value().get("pure_tool").expect("pure_tool");
        let inherited = decoded.tools.value().get("inherited").expect("inherited");
        assert_eq!(*impure_tool.runtime.value().pure.value(), Some(false));
        assert_eq!(*pure_tool.runtime.value().pure.value(), Some(true));
        assert_eq!(*inherited.runtime.value().pure.value(), None);
        assert!(impure_tool.effective_impure());
        assert!(!pure_tool.effective_impure());
        assert!(inherited.effective_impure(), "fs builtin default remains impure");
        assert_eq!(decoded.workflows.value().len(), 1);
        assert_eq!(decoded.workflows.value()[0].name, "w");
    }

    /// v14 -> v15 -> v14 preserves tool runtime purity inversion losslessly.
    /// Workflow `impure` is dropped by v14 -> v15 and is not restored because
    /// v14 never read it; absence is the truthful round-trip.
    #[test]
    fn v14_to_v15_to_v14_migration_preserves_tool_runtime_purity() {
        let source = r#"{
  version = 14,
  tools = {
    "impure_tool" = {
      kind = "builtin",
      name = "fs",
      builtin_id = "fs@v1",
      runtime = { impure = true },
    },
    "pure_tool" = {
      kind = "builtin",
      name = "fs",
      builtin_id = "fs@v1",
      runtime = { impure = false },
    },
    "inherited" = {
      kind = "builtin",
      name = "fs",
      builtin_id = "fs@v1",
    },
  },
  workflows = [
    { name = "w", impure = true, steps = [] },
  ],
}"#;
        let migrated = crate::config::nickel_io::migrate_document_source_to_version::<
            serde_json::Value,
        >(source, 15, "configuration document")
        .expect("v14->v15 migration must evaluate");
        assert_eq!(migrated["version"].as_f64(), Some(15.0));
        assert_eq!(migrated["tools"]["impure_tool"]["runtime"]["pure"].as_bool(), Some(false));
        assert_eq!(migrated["tools"]["pure_tool"]["runtime"]["pure"].as_bool(), Some(true));
        let inherited_runtime = migrated["tools"]["inherited"].get("runtime");
        assert!(
            inherited_runtime.is_none()
                || inherited_runtime.and_then(|runtime| runtime.get("pure")).is_none(),
            "inherited tool must not gain a pure override"
        );
        assert!(
            migrated["workflows"][0].get("impure").is_none(),
            "workflow impure must be dropped"
        );

        let back =
            crate::config::nickel_io::migrate_document_source_to_version::<serde_json::Value>(
                r#"{
  version = 15,
  tools = {
    "impure_tool" = {
      kind = "builtin",
      name = "fs",
      builtin_id = "fs@v1",
      runtime = { pure = false },
    },
    "pure_tool" = {
      kind = "builtin",
      name = "fs",
      builtin_id = "fs@v1",
      runtime = { pure = true },
    },
    "inherited" = {
      kind = "builtin",
      name = "fs",
      builtin_id = "fs@v1",
    },
  },
  workflows = [
    { name = "w", steps = [] },
  ],
}"#,
                14,
                "configuration document",
            )
            .expect("v15->v14 migration must evaluate");
        assert_eq!(back["version"].as_f64(), Some(14.0));
        assert_eq!(back["tools"]["impure_tool"]["runtime"]["impure"].as_bool(), Some(true));
        assert_eq!(back["tools"]["pure_tool"]["runtime"]["impure"].as_bool(), Some(false));
        let inherited_runtime = back["tools"]["inherited"].get("runtime");
        assert!(
            inherited_runtime.is_none()
                || inherited_runtime.and_then(|runtime| runtime.get("impure")).is_none(),
            "inherited tool must not gain an impure override on down-migration"
        );
        assert!(back["workflows"][0].get("impure").is_none(), "workflow impure is not restored");
    }

    /// v15 -> v16 renames step-output policy `save` to `enabled` and migrates
    /// back losslessly. Absence is preserved.
    #[test]
    fn v15_v16_round_trip_preserves_step_output_enabled() {
        let source = r"{
  version = 15,
  runtime = {
    conductor = {
      step_outputs = { save = false, retention_seconds = null },
    },
  },
}";
        let migrated = crate::config::nickel_io::migrate_document_source_to_version::<
            serde_json::Value,
        >(source, 16, "configuration document")
        .expect("v15->v16 migration must evaluate");
        assert_eq!(migrated["version"].as_f64(), Some(16.0));
        assert_eq!(
            migrated["runtime"]["conductor"]["step_outputs"]["enabled"].as_bool(),
            Some(false)
        );
        assert!(migrated["runtime"]["conductor"]["step_outputs"]["retention_seconds"].is_null());
        assert!(migrated["runtime"]["conductor"]["step_outputs"].get("save").is_none());

        let back =
            crate::config::nickel_io::migrate_document_source_to_version::<serde_json::Value>(
                r"{
  version = 16,
  runtime = {
    conductor = {
      step_outputs = { enabled = true, retention_seconds = 30 },
    },
  },
}",
                15,
                "configuration document",
            )
            .expect("v16->v15 migration must evaluate");
        assert_eq!(back["version"].as_f64(), Some(15.0));
        assert_eq!(back["runtime"]["conductor"]["step_outputs"]["save"].as_bool(), Some(true));
        assert_eq!(
            back["runtime"]["conductor"]["step_outputs"]["retention_seconds"].as_f64(),
            Some(30.0)
        );
        assert!(back["runtime"]["conductor"]["step_outputs"].get("enabled").is_none());
    }

    #[test]
    fn v6_to_v7_migration_strips_builtin_contract_without_changing_import_step_identity() {
        let v6_source = r#"{
            version = 6,
            tools = {
                "imp" = {
                    kind = "builtin",
                    name = "import",
                    builtin_id = "import@v1",
                    inputs = { "kind" = { kind = "string", required = false } },
                    default_inputs = { "kind" = "file" },
                },
            },
            workflows = [
                {
                    name = "default",
                    steps = [
                        { id = "s1", tool = "imp", inputs = { "kind" = "file", "path" = "/tmp/in.bin" } },
                    ],
                },
            ],
        }"#;
        let migrated = decode_document(v6_source.as_bytes()).expect("v6 builtin doc must migrate");
        let tool = migrated.tools.value().get("imp").expect("tool");
        assert!(tool.inputs.value().is_empty(), "migrated builtin inputs must be stripped");
        assert!(
            tool.default_inputs.value().is_empty(),
            "migrated builtin default_inputs must be stripped"
        );

        let v7_source = r#"{
            version = 7,
            tools = {
                "imp" = {
                    kind = "builtin",
                    name = "import",
                    builtin_id = "import@v1",
                },
            },
            workflows = [
                {
                    name = "default",
                    steps = [
                        { id = "s1", tool = "imp", inputs = { "kind" = "file", "path" = "/tmp/in.bin" } },
                    ],
                },
            ],
        }"#;
        let clean = decode_document(v7_source.as_bytes()).expect("clean v7 doc must load");

        let migrated_step = &migrated.workflows.value()[0].steps.value()[0];
        let clean_step = &clean.workflows.value()[0].steps.value()[0];
        let migrated_tool = migrated.tools.value().get("imp").expect("tool");
        let clean_tool = clean.tools.value().get("imp").expect("tool");

        let migrated_merged = crate::instance_key::merge_step_input_bindings(
            migrated_step.inputs.value(),
            migrated_tool,
        );
        let clean_merged =
            crate::instance_key::merge_step_input_bindings(clean_step.inputs.value(), clean_tool);
        assert_eq!(
            migrated_merged, clean_merged,
            "migration must not change import step identity inputs"
        );
    }

    #[test]
    fn v6_to_v7_migration_strips_omitted_builtin_default_input() {
        // Documents the T3 ruling: migration strips restated builtin
        // default_inputs and there is no registry default-value mechanism.
        // A v6 builtin step that omitted an input previously supplied by a
        // default_input loses that default after migration.
        let v6_source = r#"{
            version = 6,
            tools = {
                "imp" = {
                    kind = "builtin",
                    name = "import",
                    builtin_id = "import@v1",
                    inputs = { "kind" = { kind = "string", required = false } },
                    default_inputs = { "kind" = "file" },
                },
            },
            workflows = [
                {
                    name = "default",
                    steps = [
                        { id = "s1", tool = "imp", inputs = { "path" = "/tmp/in.bin" } },
                    ],
                },
            ],
        }"#;
        let migrated = decode_document(v6_source.as_bytes()).expect("v6 builtin doc must migrate");
        let tool = migrated.tools.value().get("imp").expect("tool");
        assert!(tool.inputs.value().is_empty(), "migrated builtin inputs must be stripped");
        assert!(
            tool.default_inputs.value().is_empty(),
            "migrated builtin default_inputs must be stripped"
        );

        let step = &migrated.workflows.value()[0].steps.value()[0];
        let merged = crate::instance_key::merge_step_input_bindings(step.inputs.value(), tool);
        assert_eq!(
            merged.get("kind"),
            None,
            "stripped builtin default_input is not restored; step omitted `kind` so it is absent after migration"
        );
        assert_eq!(merged.get("path").map(String::as_str), Some("/tmp/in.bin"));
    }

    /// A pre-decoded override merges exactly like the file it came from.
    ///
    /// The workflow run hands over the generated document it just saved, so
    /// this path must produce the same merged configuration as reading the
    /// file, and a different override value must win over the file.
    #[test]
    fn merge_with_override_matches_the_file_and_the_override_wins() {
        let tmp = mediapm_utils::temp::output_dir().expect("temp dir");
        let path = tmp.path().join("generated.ncl");
        let on_disk = crate::config::NickelDocument {
            runtime: mediapm_utils::value::Resolved::Explicit(
                crate::config::ConductorRuntimeConfig {
                    conductor: crate::config::RuntimeConductorConfig {
                        step_outputs: crate::config::StepOutputPolicy {
                            enabled: mediapm_utils::Value::Resolved::Explicit(true),
                            retention_seconds: mediapm_utils::Value::Resolved::Explicit(None),
                        },
                        ..crate::config::RuntimeConductorConfig::default()
                    },
                    ..crate::config::ConductorRuntimeConfig::default()
                },
            ),
            ..crate::config::NickelDocument::default()
        };
        std::fs::write(&path, encode_document(on_disk.clone()).expect("encode"))
            .expect("write document");
        let paths = vec![ConfigSource::generated(path.clone())];

        let from_file = merge_document_sources(&paths).expect("merge from file");
        let decoded = decode_document(&std::fs::read(&path).expect("read")).expect("decode");
        let from_override = merge_document_sources_with_override(&paths, &path, decoded.clone())
            .expect("merge override");
        assert_eq!(
            encode_document(from_override).expect("encode override"),
            encode_document(from_file).expect("encode file"),
            "the override must merge like the file it was decoded from"
        );

        let mut changed = decoded;
        changed.runtime.value_mut().conductor.step_outputs.enabled =
            mediapm_utils::Value::Resolved::Explicit(false);
        let merged = merge_document_sources_with_override(&paths, &path, changed)
            .expect("merge changed override");
        assert!(
            !*merged.runtime.value().conductor.step_outputs.enabled.value(),
            "the handed override, not the file, must be what the run sees"
        );
    }
    /// Documents written against different schema versions meet as equals
    /// once each is migrated to the current version: the same effective value
    /// merges cleanly, and only a real value difference conflicts.
    ///
    /// The merge compares latest-schema envelopes, so a v6 document's wire
    /// shape must never be read against a v11 document's directly.
    #[test]
    fn merge_unifies_source_versions_before_comparing_values() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let old = dir.path().join("old.ncl");
        let new = dir.path().join("new.ncl");
        std::fs::write(&old, r#"{ version = 6, runtime = { payload_staging = "copy" } }"#)
            .expect("write the v6 document");
        std::fs::write(&new, r#"{ version = 11, runtime = { payload_staging = "copy" } }"#)
            .expect("write the v11 document");

        let merged = merge_document_sources(&[ConfigSource::user(&old), ConfigSource::user(&new)])
            .expect("the same effective value at two source versions must merge");
        assert_eq!(
            *merged.runtime.value().conductor.provisioned_tools.payload_staging_strategy.value(),
            crate::config::PayloadStaging::Copy
        );

        std::fs::write(&new, r#"{ version = 11, runtime = { payload_staging = "hard_link" } }"#)
            .expect("rewrite the v11 document");
        let error = merge_document_sources(&[ConfigSource::user(&old), ConfigSource::user(&new)])
            .expect_err("a real difference must still conflict");
        assert!(
            format!("{error}").contains("payload_staging"),
            "the conflict must name the field: {error}"
        );
    }

    /// Every fixed schema field of a conductor document, as dotted paths.
    ///
    /// Top-level envelope keys plus every group and leaf of the runtime block.
    /// Per-entry payloads (`tools.<name>.*`, workflow steps, external-data
    /// entries) are content rather than schema fields: they are written as the
    /// document records them and validated by the contract round trip below.
    const CONDUCTOR_DOCUMENT_SCHEMA_FIELDS: &[&str] = &[
        "version",
        "tools",
        "workflows",
        "external_data",
        "runtime",
        "runtime.cas",
        "runtime.cas.verify_on_read",
        "runtime.cas.verify_on_read.always",
        "runtime.cas.verify_on_read.modified",
        "runtime.cas.verify_on_read.sample",
        "runtime.cas.verify_on_read.sample.denominator",
        "runtime.cas.verify_on_read.stale",
        "runtime.cas.verify_on_read.stale.timeout_seconds",
        "runtime.cas.maintenance_interval_seconds",
        "runtime.cas.reconstructed_cache_ttl_seconds",
        "runtime.conductor",
        "runtime.conductor.environment",
        "runtime.conductor.environment.platform_inherited_env_vars",
        "runtime.conductor.environment.platform_inherited_env_vars.windows",
        "runtime.conductor.environment.platform_inherited_env_vars.linux",
        "runtime.conductor.environment.platform_inherited_env_vars.macos",
        "runtime.conductor.instance_key_secret",
        "runtime.conductor.instance_key_secret.use_secret",
        "runtime.conductor.instance_key_secret.require_generated_format",
        "runtime.conductor.instance_ttl_seconds",
        "runtime.conductor.maintenance_interval_seconds",
        "runtime.conductor.provisioned_tools",
        "runtime.conductor.provisioned_tools.payload_staging_strategy",
        "runtime.conductor.provisioned_tools.ttl_seconds",
        "runtime.conductor.step_outputs",
        "runtime.conductor.step_outputs.enabled",
        "runtime.conductor.step_outputs.retention_seconds",
        "runtime.paths",
        "runtime.paths.cas_store_dir",
        "runtime.paths.conductor_cache_dir",
        "runtime.paths.conductor_config_file",
        "runtime.paths.conductor_dir",
        "runtime.paths.conductor_env_example_file",
        "runtime.paths.conductor_env_file",
        "runtime.paths.conductor_gitignore_file",
        "runtime.paths.conductor_provisioned_tools_dir",
        "runtime.paths.conductor_schemas_dir",
        "runtime.paths.conductor_state_config_file",
        "runtime.paths.conductor_step_outputs_dir",
    ];

    /// A default document whose step-output path is resolved and spelled.
    fn explicit_default_document(step_outputs: &str) -> NickelDocument {
        let p = |s: &str| mediapm_utils::Value::Resolved::Explicit(std::path::PathBuf::from(s));
        let mut runtime = crate::config::ConductorRuntimeConfig {
            paths: crate::config::RuntimePathsConfig {
                cas_store_dir: p("store"),
                conductor_cache_dir: p("cache"),
                conductor_config_file: p("conductor.ncl"),
                conductor_dir: p("."),
                conductor_env_example_file: p(".env.example"),
                conductor_env_file: p(".env"),
                conductor_gitignore_file: p(".gitignore"),
                conductor_provisioned_tools_dir: p("tools"),
                conductor_schemas_dir: p("schemas"),
                conductor_state_config_file: p("state.json"),
                conductor_step_outputs_dir: p(step_outputs),
            },
            ..crate::config::ConductorRuntimeConfig::default()
        };
        runtime.cas.verify_on_read = mediapm_utils::Value::Resolved::Explicit(
            crate::config::VerifyOnReadConfig::explicit_default(),
        );
        NickelDocument {
            runtime: mediapm_utils::value::Resolved::Explicit(runtime),
            ..NickelDocument::default()
        }
    }

    /// Collects the dotted paths of one JSON value, groups included.
    ///
    /// A JSON `null` is not a stated value: an optional leaf whose strategy is
    /// disabled serializes as `null`, and that is exactly the absence the
    /// coverage test must see.
    fn collect_leaf_paths(
        value: &serde_json::Value,
        prefix: &str,
        out: &mut std::collections::BTreeSet<String>,
    ) {
        if value.is_null() {
            return;
        }
        out.insert(prefix.to_string());
        if let serde_json::Value::Object(entries) = value {
            for (key, entry) in entries {
                let path = if prefix.is_empty() { key.clone() } else { format!("{prefix}.{key}") };
                collect_leaf_paths(entry, &path, out);
            }
        }
    }

    /// The schema paths the production encoder actually stated.
    ///
    /// Decodes the Nickel source [`encode_generated_document`] wrote and
    /// re-serializes the presence-preserving envelope: every top-level field
    /// and runtime group is stated by construction, while a leaf appears only
    /// when the emitted source carried it. Reading the production output is
    /// the point: a re-implementation of the encode steps could keep passing
    /// after the encoder lost a field.
    fn stated_schema_paths(bytes: &[u8]) -> std::collections::BTreeSet<String> {
        let (_version, envelope) =
            decode_document_envelope(bytes).expect("the generated document decodes");
        let value = serde_json::to_value(v_latest::NickelEnvelopeExplicit(envelope))
            .expect("the explicit envelope serializes");
        let mut paths = std::collections::BTreeSet::new();
        collect_leaf_paths(&value, "", &mut paths);
        // The root path is the document itself, not a field.
        paths.remove("");
        paths
    }

    /// Schema fields stated only when their verify strategy is enabled.
    ///
    /// A disabled strategy is `None`, which emits no nested leaves; the
    /// fields are legitimate absences rather than encoder gaps in that case.
    const CONDITIONAL_SCHEMA_FIELDS: &[(&str, &str)] = &[
        ("runtime.cas.verify_on_read.sample", "stated only when sampled verification is enabled"),
        (
            "runtime.cas.verify_on_read.sample.denominator",
            "stated only when sampled verification is enabled",
        ),
        ("runtime.cas.verify_on_read.stale", "stated only when stale verification is enabled"),
        (
            "runtime.cas.verify_on_read.stale.timeout_seconds",
            "stated only when stale verification is enabled",
        ),
    ];

    /// The production encoder writes every schema field except the documented
    /// exceptions, and each exception is a real schema field with a reason.
    ///
    /// Both the default document and one with every verify strategy disabled
    /// are read back from their emitted source. The disabled case moves the
    /// strategy parameters into [`CONDITIONAL_SCHEMA_FIELDS`], because a
    /// disabled strategy legitimately states no nested leaves.
    #[test]
    fn generated_document_covers_every_schema_field_except_documented_exceptions() {
        let mut disabled = explicit_default_document("outputs");
        disabled.runtime.value_mut().cas.verify_on_read =
            mediapm_utils::Value::Resolved::Explicit(crate::config::VerifyOnReadConfig::DISABLED);

        let conditional: std::collections::BTreeSet<String> =
            CONDITIONAL_SCHEMA_FIELDS.iter().map(|(field, _)| (*field).to_string()).collect();
        let exceptions = CONDUCTOR_GENERATED_DOCUMENT_EXPLICIT_EXCEPTIONS;
        let exception_fields: std::collections::BTreeSet<String> =
            exceptions.iter().map(|exception| exception.field.to_string()).collect();
        let schema: std::collections::BTreeSet<String> =
            CONDUCTOR_DOCUMENT_SCHEMA_FIELDS.iter().map(|field| (*field).to_string()).collect();

        for (label, document, conditionally_absent) in [
            ("defaults", explicit_default_document("outputs"), std::collections::BTreeSet::new()),
            ("disabled verify", disabled, conditional.clone()),
        ] {
            let bytes = encode_generated_document(document)
                .unwrap_or_else(|error| panic!("{label}: encode the generated document: {error}"));
            let emitted = stated_schema_paths(&bytes);

            let mut allowed_missing = exception_fields.clone();
            allowed_missing.extend(conditionally_absent);
            let uncovered: Vec<&String> = schema
                .difference(&emitted)
                .filter(|field| !allowed_missing.contains(*field))
                .collect();
            assert!(
                uncovered.is_empty(),
                "{label}: schema fields missing from the emitted document: {uncovered:?}"
            );
            let emitted_by_exception: Vec<&String> =
                exception_fields.intersection(&emitted).collect();
            assert!(
                emitted_by_exception.is_empty(),
                "{label}: fields listed as exceptions but still emitted: {emitted_by_exception:?}"
            );
            let undocumented: Vec<&String> = emitted.difference(&schema).collect();
            assert!(
                undocumented.is_empty(),
                "{label}: emitted fields absent from the schema list: {undocumented:?}"
            );
        }

        for exception in exceptions {
            assert!(
                !exception.reason.trim().is_empty(),
                "exception '{}' needs an owner justification",
                exception.field
            );
            assert!(
                schema.contains(exception.field),
                "exception '{}' is not a schema field",
                exception.field
            );
        }
        for (field, reason) in CONDITIONAL_SCHEMA_FIELDS {
            assert!(!reason.trim().is_empty(), "conditional field '{field}' needs a reason");
            assert!(schema.contains(*field), "conditional field '{field}' is not a schema field");
        }
    }

    /// A missing user document is the minimal schema-valid document, without
    /// the generated-file banner.
    #[test]
    fn user_document_is_minimal_and_unbannered() {
        let bytes = encode_user_document().expect("encode the user document");
        let source = std::str::from_utf8(&bytes).expect("nickel source is utf-8");
        assert_eq!(
            source.lines().next(),
            Some("{"),
            "the user document opens with the Nickel record, not the generated banner: {source}"
        );
        assert!(
            !source.starts_with(mediapm_utils::generated::GENERATED_FILE_BANNER),
            "a user document is not machine-owned and carries no generated banner: {source}"
        );
        let decoded = decode_document(&bytes).expect("the minimal document satisfies the contract");
        assert_eq!(decoded.runtime, NickelDocument::default().runtime);
        assert!(
            decoded.tools.value().is_empty()
                && decoded.workflows.value().is_empty()
                && decoded.external_data.value().is_empty()
        );
    }

    /// The user-document exception list is the only place a schema-field
    /// omission is allowed, and its declared mechanism is the minimal
    /// `{ version = <latest> }` document.
    ///
    /// `*` means the whole user-owned document is intentionally minimal (no
    /// generated-file banner, no tool/workflow/external-data/runtime fields)
    /// because a rank-0 all-explicit footing would outrank generated defaults.
    #[test]
    fn user_document_explicit_exception_list_matches_the_minimal_mechanism() {
        assert!(
            !CONDUCTOR_USER_DOCUMENT_EXPLICIT_EXCEPTIONS.is_empty(),
            "the user document must declare its whole-document exception explicitly"
        );
        for exception in CONDUCTOR_USER_DOCUMENT_EXPLICIT_EXCEPTIONS {
            assert!(
                !exception.field.trim().is_empty(),
                "user-document exception field must be non-empty"
            );
            assert!(
                !exception.reason.trim().is_empty(),
                "user-document exception '{}' needs an owner justification",
                exception.field
            );
        }
        assert_eq!(
            CONDUCTOR_USER_DOCUMENT_EXPLICIT_EXCEPTIONS,
            &[ExplicitFieldException {
                field: "*",
                reason: "user-owned intent: a missing file is created as the minimal schema-valid \
                         document, because an all-explicit user footing would outrank the generated \
                         document in the ranked merge for values the owner never chose",
            }],
            "the user document's only exception is the whole-document minimal-doc mechanism"
        );

        // Declared mechanism for `*`: encode_user_document() emits the minimal
        // schema-valid document (version only) with no generated-file banner and
        // no other schema fields. Nickel serializes omitted-optional fields, so
        // the mechanism is proven by the encoded source stating only `version`
        // (and by the decoded document resolving to pure defaults).
        let bytes = encode_user_document().expect("encode the user document");
        let source = std::str::from_utf8(&bytes).expect("nickel source is utf-8");
        assert!(
            !source.starts_with(mediapm_utils::generated::GENERATED_FILE_BANNER),
            "the minimal user document mechanism must not stamp a generated-file banner: {source}"
        );
        let version_key = format!("version = {}", latest_version());
        assert!(
            source.contains(&version_key),
            "the minimal user document must pin the latest version: {source}"
        );
        for forbidden in ["tools", "workflows", "external_data", "runtime"] {
            assert!(
                !source.contains(&format!("{forbidden} ="))
                    && !source.contains(&format!("{forbidden}=")),
                "the minimal user document must not state `{forbidden}`; it states only version: {source}"
            );
        }
        let decoded = decode_document(&bytes).expect("minimal user document decodes");
        let default_doc = NickelDocument::default();
        assert_eq!(
            decoded.runtime, default_doc.runtime,
            "minimal user document resolves to the default runtime"
        );
        assert!(decoded.tools.value().is_empty(), "minimal user document has no tools");
        assert!(decoded.workflows.value().is_empty(), "minimal user document has no workflows");
        assert!(
            decoded.external_data.value().is_empty(),
            "minimal user document has no external_data"
        );
    }

    /// The generated document loads back through the contract with the same
    /// resolved runtime it was written from.
    #[test]
    fn generated_document_round_trips_through_the_contract() {
        let document = explicit_default_document("outputs");
        let bytes = encode_generated_document(document.clone()).expect("encode generated doc");
        let decoded = decode_document(&bytes).expect("the generated document satisfies v14");

        let round_tripped =
            encode_generated_document(decoded.clone()).expect("re-encode the generated document");
        let decoded_again =
            decode_document(&round_tripped).expect("re-decoded document satisfies the contract");
        assert_eq!(
            decoded_again.runtime, decoded.runtime,
            "every runtime value survives the round trip"
        );
        assert!(decoded.tools.value().is_empty(), "an empty tool map round-trips as empty");
        assert!(
            decoded.workflows.value().is_empty(),
            "an empty workflow list round-trips as empty"
        );
        assert!(decoded.external_data.value().is_empty(), "an empty external-data map round-trips");

        // The step-output path is written exactly as the caller spelled it,
        // relative to the config directory, not silently emptied.
        let source = std::str::from_utf8(&bytes).expect("nickel source is utf-8");
        assert!(
            source.contains("conductor_step_outputs_dir = \"outputs\""),
            "the resolved path must be stated: {source}"
        );
    }

    /// A generated document's explicit defaults stay weak: a user document at
    /// rank 0 wins over every value, and only an equal-rank disagreement is a
    /// conflict.
    #[test]
    fn generated_explicit_defaults_stay_weak_under_the_ranked_merge() {
        let dir = mediapm_utils::temp::output_dir().expect("temp dir");
        let generated = dir.path().join("conductor.generated.ncl");
        let user = dir.path().join("conductor.ncl");

        std::fs::write(
            &generated,
            encode_generated_document(explicit_default_document("outputs")).expect("encode"),
        )
        .expect("write generated document");
        let user_document = NickelDocument {
            runtime: mediapm_utils::value::Resolved::Explicit(
                crate::config::ConductorRuntimeConfig {
                    conductor: crate::config::RuntimeConductorConfig {
                        instance_ttl_seconds: mediapm_utils::Value::Resolved::Explicit(60),
                        ..crate::config::RuntimeConductorConfig::default()
                    },
                    ..crate::config::ConductorRuntimeConfig::default()
                },
            ),
            ..NickelDocument::default()
        };
        std::fs::write(&user, encode_document(user_document).expect("encode user document"))
            .expect("write user document");

        let merged = merge_document_sources(&[
            ConfigSource::generated(&generated),
            ConfigSource::user(&user),
        ])
        .expect("a user value beats a generated default");
        assert_eq!(
            *merged.runtime.value().conductor.instance_ttl_seconds.value(),
            60,
            "rank 0 wins even though the generated document states the default explicitly"
        );

        // Two documents on the same generated footing that state different
        // explicit values conflict instead of one silently winning.
        let other = dir.path().join("other.generated.ncl");
        let mut conflicting = explicit_default_document("outputs");
        conflicting.runtime.value_mut().conductor.instance_ttl_seconds =
            mediapm_utils::Value::Resolved::Explicit(60);
        std::fs::write(&other, encode_generated_document(conflicting).expect("encode"))
            .expect("write second generated document");
        let error = merge_document_sources(&[
            ConfigSource::generated(&generated),
            ConfigSource::generated(&other),
        ])
        .expect_err("equal-rank explicit values that differ must conflict");
        assert!(
            format!("{error}").contains("instance_ttl_seconds"),
            "the conflict must name the field: {error}"
        );
    }

    fn evaluate_v14_contract_expression(expr: &str) -> Result<serde_json::Value, ConductorError> {
        let workspace =
            mediapm_utils::temp::output_dir().map_err(|source_err| ConductorError::Io {
                operation: "creating Nickel workspace for v14 contract test".to_string(),
                path: std::env::temp_dir(),
                source: source_err,
            })?;
        for (name, source) in contract_sources() {
            let path = workspace.path().join(name);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).map_err(|err| ConductorError::Io {
                    operation: format!("create contract dir for {name}"),
                    path: parent.to_path_buf(),
                    source: err,
                })?;
            }
            std::fs::write(&path, source).map_err(|err| ConductorError::Io {
                operation: format!("write embedded {name}"),
                path,
                source: err,
            })?;
        }
        let wrapper_path = workspace.path().join("evaluate_expr.ncl");
        std::fs::write(&wrapper_path, format!("let v14 = import \"config/v14.ncl\" in\n{expr}\n"))
            .map_err(|err| ConductorError::Io {
                operation: "write v14 expression wrapper".to_string(),
                path: wrapper_path.clone(),
                source: err,
            })?;
        super::super::nickel_io::evaluate_main_file_as(
            &wrapper_path,
            "evaluating v14 contract expression",
        )
    }

    /// v14 contract accepts a minimal document and rejects wrong-context/removed keys.
    #[test]
    fn v14_contract_rejects_wrong_context_and_removed_keys() {
        evaluate_v14_contract_expression("v14.validate_document_v14 ({ version = 14 })")
            .expect("minimal v14 document must validate");

        for (name, source) in [
            (
                "mediapm_dir rejected in conductor context",
                r#"v14.validate_document_v14 ({ version = 14, runtime = { paths = { mediapm_dir = ".mediapm" } } })"#,
            ),
            (
                "mediapm_* key rejected in conductor context",
                r#"v14.validate_document_v14 ({ version = 14, runtime = { paths = { mediapm_cache_dir = ".mediapm/cache" } } })"#,
            ),
            (
                "env_generated_file removed",
                r#"v14.validate_document_v14 ({ version = 14, runtime = { paths = { env_generated_file = ".env.generated" } } })"#,
            ),
            (
                "old lifecycle group removed",
                r"v14.validate_document_v14 ({ version = 14, runtime = { lifecycle = {} } })",
            ),
            (
                "old top-level step_outputs removed",
                r"v14.validate_document_v14 ({ version = 14, runtime = { step_outputs = { save = true } } })",
            ),
            (
                "old top-level instance_key_secret removed",
                r"v14.validate_document_v14 ({ version = 14, runtime = { instance_key_secret = { use_secret = true } } })",
            ),
            (
                "unknown field rejected in runtime.cas",
                r"v14.validate_document_v14 ({ version = 14, runtime = { cas = { bogus_field = 1 } } })",
            ),
            (
                "unknown field rejected in runtime.conductor",
                r"v14.validate_document_v14 ({ version = 14, runtime = { conductor = { bogus_field = 1 } } })",
            ),
            (
                "unknown field rejected in runtime.paths",
                r"v14.validate_document_v14 ({ version = 14, runtime = { paths = { bogus_field = 1 } } })",
            ),
        ] {
            let err = evaluate_v14_contract_expression(source).expect_err(name);
            let msg = err.to_string();
            assert!(!msg.is_empty(), "{name}: error must not be empty");
        }
    }

    /// v13 -> v14 migration preserves explicit values and moves fields.
    #[test]
    fn v13_to_v14_migration_preserves_explicit_values() {
        let source = r#"{
  version = 13,
  runtime = {
    environment = { platform_inherited_env_vars = { linux = ["PATH"] } },
    conductor = { provisioned_tool_payload_staging = "copy" },
    paths = {
      step_outputs = ".conductor/outputs",
      conductor_config = "conductor.ncl",
      conductor_generated_config = "conductor.generated.ncl",
      conductor_state_config = ".conductor/state.json",
      conductor_schema_dir = ".conductor/config/conductor",
      env_file = ".conductor/.env",
      env_generated_file = ".conductor/.env.generated",
    },
    lifecycle = {
      instance_ttl_seconds = 11,
      conductor_maintenance_interval_seconds = 22,
      cas_maintenance_interval_seconds = 33,
      provisioned_tool_ttl_seconds = 44,
      cas_reconstructed_cache_ttl_seconds = 55,
    },
    cas = { verify_on_read = true },
    step_outputs = { save = false, retention_seconds = 9 },
    instance_key_secret = { use_secret = false, require_generated_format = true },
  },
}"#;
        let migrated = crate::config::nickel_io::migrate_document_source_to_version::<
            serde_json::Value,
        >(source, 14, "configuration document")
        .expect("v13->v14 migration must evaluate");
        assert_eq!(migrated["version"].as_f64(), Some(14.0));
        let runtime = &migrated["runtime"];
        assert!(runtime.get("lifecycle").is_none());
        assert!(runtime.get("environment").is_none());
        assert!(runtime.get("step_outputs").is_none());
        assert!(runtime.get("instance_key_secret").is_none());

        let paths = &runtime["paths"];
        assert_eq!(paths["conductor_step_outputs_dir"].as_str(), Some(".conductor/outputs"));
        assert_eq!(paths["conductor_config_file"].as_str(), Some("conductor.ncl"));
        assert_eq!(paths["conductor_state_config_file"].as_str(), Some(".conductor/state.json"));
        assert_eq!(paths["conductor_schema_dir"].as_str(), Some(".conductor/config/conductor"));
        assert_eq!(paths["conductor_env_file"].as_str(), Some(".conductor/.env"));
        assert!(paths.get("env_generated_file").is_none(), "env_generated_file must be dropped");
        assert!(
            paths.get("conductor_generated_config").is_none(),
            "conductor_generated_config must be dropped"
        );

        let cas = &runtime["cas"];
        assert_eq!(cas["verify_on_read"].as_bool(), Some(true));
        assert_eq!(cas["maintenance_interval_seconds"].as_f64(), Some(33.0));
        assert_eq!(cas["reconstructed_cache_ttl_seconds"].as_f64(), Some(55.0));

        let conductor = &runtime["conductor"];
        assert_eq!(conductor["instance_ttl_seconds"].as_f64(), Some(11.0));
        assert_eq!(conductor["maintenance_interval_seconds"].as_f64(), Some(22.0));
        assert_eq!(conductor["provisioned_tools"]["ttl_seconds"].as_f64(), Some(44.0));
        assert_eq!(
            conductor["provisioned_tools"]["payload_staging_strategy"].as_str(),
            Some("copy")
        );
        assert_eq!(conductor["step_outputs"]["save"].as_bool(), Some(false));
        assert_eq!(conductor["step_outputs"]["retention_seconds"].as_f64(), Some(9.0));
        assert_eq!(conductor["instance_key_secret"]["use_secret"].as_bool(), Some(false));
        assert_eq!(
            conductor["environment"]["platform_inherited_env_vars"]["linux"][0].as_str(),
            Some("PATH")
        );

        evaluate_v14_contract_expression(
            "v14.validate_document_v14 (let shared = (import \"config/mod.ncl\") in shared.migrate_to 14 ({ version = 13, runtime = { lifecycle = { instance_ttl_seconds = 11 } } }))",
        )
        .expect("migrated v14 document must satisfy v14 contract");
    }

    /// v14 -> v13 down-migration preserves representable values and drops lossy v14-only fields.
    #[test]
    fn v14_to_v13_migration_is_lossy_only_for_new_or_derived_path_fields() {
        let source = r#"{
  version = 14,
  runtime = {
    paths = {
      conductor_dir = ".conductor",
      conductor_cache_dir = ".conductor/cache",
      conductor_config_file = "conductor.ncl",
      conductor_schema_dir = ".conductor/config/conductor",
      conductor_state_config_file = ".conductor/state.json",
      conductor_env_file = ".conductor/.env",
      conductor_step_outputs_dir = ".conductor/outputs",
      conductor_gitignore_file = ".conductor/.gitignore",
      conductor_env_example_file = ".conductor/.env.example",
      cas_store_dir = ".conductor/store",
      conductor_provisioned_tools_dir = ".conductor/tools",
    },
    cas = {
      verify_on_read = true,
      maintenance_interval_seconds = 33,
      reconstructed_cache_ttl_seconds = 55,
    },
    conductor = {
      environment = { platform_inherited_env_vars = { linux = ["PATH"] } },
      provisioned_tools = { payload_staging_strategy = "copy", ttl_seconds = 44 },
      instance_key_secret = { use_secret = false, require_generated_format = true },
      step_outputs = { save = false, retention_seconds = 9 },
      instance_ttl_seconds = 11,
      maintenance_interval_seconds = 22,
    },
  },
}"#;
        let migrated = crate::config::nickel_io::migrate_document_source_to_version::<
            serde_json::Value,
        >(source, 13, "configuration document")
        .expect("v14->v13 migration must evaluate");
        assert_eq!(migrated["version"].as_f64(), Some(13.0));
        let runtime = &migrated["runtime"];

        let paths = &runtime["paths"];
        assert_eq!(paths["conductor_config"].as_str(), Some("conductor.ncl"));
        assert_eq!(paths["conductor_state_config"].as_str(), Some(".conductor/state.json"));
        assert_eq!(paths["conductor_schema_dir"].as_str(), Some(".conductor/config/conductor"));
        assert_eq!(paths["env_file"].as_str(), Some(".conductor/.env"));
        assert_eq!(paths["step_outputs"].as_str(), Some(".conductor/outputs"));
        assert!(
            paths.get("env_generated_file").is_none(),
            "env_generated_file is not representable in v14/v13 round-trip"
        );
        assert!(
            paths.get("conductor_generated_config").is_none(),
            "generated conductor config path is not representable in v14 conductor context"
        );
        assert!(paths.get("conductor_dir").is_none(), "lossy v14-only path must be dropped");
        assert!(paths.get("conductor_cache_dir").is_none(), "lossy v14-only path must be dropped");
        assert!(
            paths.get("conductor_gitignore_file").is_none(),
            "lossy v14-only path must be dropped"
        );
        assert!(
            paths.get("conductor_env_example_file").is_none(),
            "lossy v14-only path must be dropped"
        );
        assert!(paths.get("cas_store_dir").is_none(), "lossy v14-only path must be dropped");
        assert!(
            paths.get("conductor_provisioned_tools_dir").is_none(),
            "lossy v14-only path must be dropped"
        );

        assert_eq!(runtime["lifecycle"]["instance_ttl_seconds"].as_f64(), Some(11.0));
        assert_eq!(
            runtime["lifecycle"]["conductor_maintenance_interval_seconds"].as_f64(),
            Some(22.0)
        );
        assert_eq!(runtime["lifecycle"]["cas_maintenance_interval_seconds"].as_f64(), Some(33.0));
        assert_eq!(runtime["lifecycle"]["provisioned_tool_ttl_seconds"].as_f64(), Some(44.0));
        assert_eq!(
            runtime["lifecycle"]["cas_reconstructed_cache_ttl_seconds"].as_f64(),
            Some(55.0)
        );
        assert_eq!(runtime["conductor"]["provisioned_tool_payload_staging"].as_str(), Some("copy"));
        assert_eq!(runtime["cas"]["verify_on_read"].as_bool(), Some(true));
        assert_eq!(runtime["step_outputs"]["save"].as_bool(), Some(false));
        assert_eq!(runtime["instance_key_secret"]["use_secret"].as_bool(), Some(false));
        assert_eq!(
            runtime["environment"]["platform_inherited_env_vars"]["linux"][0].as_str(),
            Some("PATH")
        );
    }

    /// v6->v5 down-migration preserves explicit step max_retries and preserves
    /// omission (null/absent max_retries means the override is dropped, falling
    /// back to the v5 default). Tool runtime max_concurrent_calls omission is
    /// preserved.
    #[test]
    fn v6_v5_down_migration_preserves_step_retry_presence_and_omission() {
        let down: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{
            version = 6,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    runtime = { max_retries = 2 },
                },
            },
            workflows = [{
                name = "w",
                steps = [
                    { id = "s1", tool = "t", runtime = { max_retries = 3 } },
                    { id = "s2", tool = "t", runtime = { max_retries = null } },
                    { id = "s3", tool = "t", runtime = {} },
                    { id = "s4", tool = "t" },
                ],
            }],
        }"#,
                5,
                "configuration document",
            )
            .expect("v6 migrates down to v5");
        assert_eq!(down["version"].as_f64(), Some(5.0));
        // Explicit numeric max_retries preserved as bare v5 field.
        assert_eq!(
            down["workflows"][0]["steps"][0]["max_retries"].as_f64(),
            Some(3.0),
            "explicit step max_retries must be preserved on v6->v5: {down}"
        );
        assert!(
            down["workflows"][0]["steps"][0].get("runtime").is_none(),
            "v5 step must not carry a runtime group: {down}"
        );
        // Null max_retries (inherit tool) is dropped - v5 has no nullable retry.
        assert!(
            down["workflows"][0]["steps"][1].get("max_retries").is_none(),
            "null max_retries must be dropped on v6->v5 (falls back to v5 default): {down}"
        );
        // Empty runtime / no runtime also produce no max_retries.
        assert!(
            down["workflows"][0]["steps"][2].get("max_retries").is_none(),
            "empty runtime must not inject max_retries on v6->v5: {down}"
        );
        assert!(
            down["workflows"][0]["steps"][3].get("max_retries").is_none(),
            "absent runtime must not inject max_retries on v6->v5: {down}"
        );
        // Tool runtime max_concurrent_calls absent stays absent.
        assert!(
            down["tools"]["t"]["runtime"]
                .get("max_concurrent_calls")
                .is_none(),
            "absent max_concurrent_calls must not be injected on v6->v5: {down}"
        );
        // Other tool runtime fields preserved.
        assert_eq!(
            down["tools"]["t"]["runtime"]["max_retries"].as_f64(),
            Some(2.0),
            "tool runtime max_retries must be preserved: {down}"
        );
    }

    /// v7->v6 down-migration stringifies array step inputs and preserves
    /// omission/non-array values (no injection).
    #[test]
    fn v7_v6_down_migration_preserves_input_presence_and_stringifies_arrays() {
        let down: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{
            version = 7,
            workflows = [{
                name = "w",
                steps = [
                    { id = "s1", tool = "t", inputs = { a = ["x", "y"], b = "plain" } },
                    { id = "s2", tool = "t" },
                ],
            }],
        }"#,
                6,
                "configuration document",
            )
            .expect("v7 migrates down to v6");
        assert_eq!(down["version"].as_f64(), Some(6.0));
        let a = down["workflows"][0]["steps"][0]["inputs"]["a"]
            .as_str()
            .expect("array input must be stringified on v7->v6");
        let parsed: serde_json::Value =
            serde_json::from_str(a).expect("stringified array input must be valid JSON");
        assert_eq!(
            parsed,
            serde_json::json!(["x", "y"]),
            "array input content must be preserved on v7->v6: {down}"
        );
        assert_eq!(
            down["workflows"][0]["steps"][0]["inputs"]["b"],
            serde_json::json!("plain"),
            "string input must be preserved on v7->v6: {down}"
        );
        assert!(
            down["workflows"][0]["steps"][1].get("inputs").is_none(),
            "omitted inputs must stay omitted on v7->v6: {down}"
        );
    }

    /// v7<->v8 preserves explicit/omitted presence: v7->v8 drops
    /// `runtime.payload_root` but preserves other runtime fields and omission;
    /// v8->v7 preserves the document shape (no payload_root injection).
    #[test]
    fn v7_v8_migration_preserves_runtime_presence_and_drops_payload_root() {
        let up: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{
            version = 7,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    runtime = { payload_root = "/tmp/payload", max_retries = 2 },
                },
                "no_payload" = {
                    kind = "executable",
                    name = "no_payload",
                    command = ["true"],
                    runtime = { max_retries = 1 },
                },
                "no_runtime" = {
                    kind = "executable",
                    name = "no_runtime",
                    command = ["true"],
                },
            },
        }"#,
                8,
                "configuration document",
            )
            .expect("v7 migrates up to v8");
        assert_eq!(up["version"].as_f64(), Some(8.0));
        assert!(
            up["tools"]["t"]["runtime"].get("payload_root").is_none(),
            "payload_root must be dropped on v7->v8: {up}"
        );
        assert_eq!(
            up["tools"]["t"]["runtime"]["max_retries"].as_f64(),
            Some(2.0),
            "other runtime fields must be preserved on v7->v8: {up}"
        );
        assert!(
            up["tools"]["no_payload"]["runtime"]
                .get("payload_root")
                .is_none(),
            "absent payload_root must stay absent on v7->v8: {up}"
        );
        assert_eq!(
            up["tools"]["no_payload"]["runtime"]["max_retries"].as_f64(),
            Some(1.0),
        );
        assert!(
            up["tools"]["no_runtime"].get("runtime").is_none(),
            "absent runtime must stay absent on v7->v8: {up}"
        );

        let down: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{
            version = 8,
            tools = {
                "t" = {
                    kind = "executable",
                    name = "t",
                    command = ["true"],
                    runtime = { max_retries = 2 },
                },
            },
        }"#,
                7,
                "configuration document",
            )
            .expect("v8 migrates down to v7");
        assert_eq!(down["version"].as_f64(), Some(7.0));
        assert!(
            down["tools"]["t"]["runtime"].get("payload_root").is_none(),
            "v8->v7 must not inject payload_root (omission preserved): {down}"
        );
        assert_eq!(
            down["tools"]["t"]["runtime"]["max_retries"].as_f64(),
            Some(2.0),
            "runtime fields must be preserved on v8->v7: {down}"
        );
    }

    /// v12<->v13 preserves explicit/omitted presence for the payload-staging
    /// move (`runtime.materialization.payload_staging` <->
    /// `runtime.conductor.provisioned_tool_payload_staging`) and keeps omission
    /// when the field is absent.
    #[test]
    fn v12_v13_migration_preserves_payload_staging_presence_and_omission() {
        let up: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{
            version = 12,
            runtime = {
                materialization = { payload_staging = "copy" },
            },
        }"#,
                13,
                "configuration document",
            )
            .expect("v12 migrates up to v13");
        assert_eq!(up["version"].as_f64(), Some(13.0));
        assert_eq!(
            up["runtime"]["conductor"]["provisioned_tool_payload_staging"],
            serde_json::json!("copy"),
            "payload_staging must move to conductor.provisioned_tool_payload_staging: {up}"
        );
        assert!(
            up["runtime"].get("materialization").is_none(),
            "v12 materialization group must be removed on v12->v13: {up}"
        );

        let up_omitted: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{ version = 12, runtime = { materialization = {} } }"#,
                13,
                "configuration document",
            )
            .expect("v12 without payload_staging migrates up");
        assert!(
            up_omitted["runtime"].get("conductor").is_none(),
            "absent payload_staging must not inject conductor group: {up_omitted}"
        );
        assert!(
            up_omitted["runtime"].get("materialization").is_none(),
            "empty materialization must not survive as v13 field: {up_omitted}"
        );

        let down: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{
            version = 13,
            runtime = {
                conductor = { provisioned_tool_payload_staging = "copy" },
                paths = { step_outputs = "out", conductor_config_file = "c.ncl" },
            },
        }"#,
                12,
                "configuration document",
            )
            .expect("v13 migrates down to v12");
        assert_eq!(down["version"].as_f64(), Some(12.0));
        assert_eq!(
            down["runtime"]["materialization"]["payload_staging"],
            serde_json::json!("copy"),
            "provisioned_tool_payload_staging must move back to materialization.payload_staging: {down}"
        );
        assert!(
            down["runtime"].get("conductor").is_none(),
            "v13 conductor group must not survive on v13->v12: {down}"
        );
        assert_eq!(
            down["runtime"]["paths"]["step_outputs"],
            serde_json::json!("out"),
            "step_outputs path must be preserved on v13->v12: {down}"
        );
        assert!(
            down["runtime"]["paths"].get("conductor_config_file").is_none(),
            "v13-only path fields must be dropped on v13->v12: {down}"
        );

        let down_omitted: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{ version = 13, runtime = { conductor = {} } }"#,
                12,
                "configuration document",
            )
            .expect("v13 without payload_staging migrates down");
        assert!(
            down_omitted["runtime"].get("materialization").is_none(),
            "absent payload_staging must not inject materialization on v13->v12: {down_omitted}"
        );
    }

    /// v16<->v17 preserves explicit/omitted presence for the renamed conductor
    /// schema-dir path field (including explicit values equal to the old
    /// default). No runtime/paths group is injected when absent.
    #[test]
    fn v16_v17_migration_preserves_schema_dir_presence_and_old_default_values() {
        let up: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{
            version = 16,
            runtime = {
                paths = {
                    conductor_schema_dir = "custom/schemas",
                },
            },
        }"#,
                17,
                "configuration document",
            )
            .expect("v16 migrates up to v17");
        assert_eq!(up["version"].as_f64(), Some(17.0));
        assert_eq!(
            up["runtime"]["paths"]["conductor_schemas_dir"],
            serde_json::json!("custom/schemas"),
            "conductor_schema_dir must be renamed to conductor_schemas_dir: {up}"
        );
        assert!(
            up["runtime"]["paths"].get("conductor_schema_dir").is_none(),
            "old key must not remain after up migration: {up}"
        );

        // Explicit value equal to old default is preserved verbatim.
        let up_default: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{ version = 16, runtime = { paths = { conductor_schema_dir = ".mediapm/schemas/conductor" } } }"#,
                17,
                "configuration document",
            )
            .expect("v16 old-default schema dir migrates up");
        assert_eq!(
            up_default["runtime"]["paths"]["conductor_schemas_dir"],
            serde_json::json!(".mediapm/schemas/conductor"),
        );

        // Omitted key stays omitted.
        let up_omitted: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{ version = 16, runtime = { paths = {} } }"#,
                17,
                "configuration document",
            )
            .expect("v16 without schema dir migrates up");
        assert!(
            up_omitted["runtime"]["paths"]
                .get("conductor_schemas_dir")
                .is_none(),
            "omitted conductor_schema_dir must not be injected: {up_omitted}"
        );

        // Absent runtime/paths: no injection.
        let up_no_paths: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{ version = 16, runtime = {} }"#,
                17,
                "configuration document",
            )
            .expect("v16 empty runtime migrates up");
        assert_eq!(
            up_no_paths,
            serde_json::json!({ "version": 17.0, "runtime": {} })
        );

        let down: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{
            version = 17,
            runtime = {
                paths = {
                    conductor_schemas_dir = "custom/schemas",
                },
            },
        }"#,
                16,
                "configuration document",
            )
            .expect("v17 migrates down to v16");
        assert_eq!(down["version"].as_f64(), Some(16.0));
        assert_eq!(
            down["runtime"]["paths"]["conductor_schema_dir"],
            serde_json::json!("custom/schemas"),
            "conductor_schemas_dir must be renamed back to conductor_schema_dir: {down}"
        );
        assert!(
            down["runtime"]["paths"].get("conductor_schemas_dir").is_none(),
            "new key must not remain after down migration: {down}"
        );

        let down_default: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{ version = 17, runtime = { paths = { conductor_schemas_dir = ".mediapm/schemas/conductor" } } }"#,
                16,
                "configuration document",
            )
            .expect("v17 old-default schema dir migrates down");
        assert_eq!(
            down_default["runtime"]["paths"]["conductor_schema_dir"],
            serde_json::json!(".mediapm/schemas/conductor"),
        );

        let down_omitted: serde_json::Value =
            crate::config::nickel_io::migrate_document_source_to_version(
                r#"{ version = 17, runtime = { paths = {} } }"#,
                16,
                "configuration document",
            )
            .expect("v17 empty paths migrate down");
        assert!(
            down_omitted["runtime"]["paths"]
                .get("conductor_schema_dir")
                .is_none(),
            "omitted conductor_schemas_dir must not be injected on down: {down_omitted}"
        );
    }
}

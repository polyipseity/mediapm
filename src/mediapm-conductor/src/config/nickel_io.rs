//! Low-level Nickel evaluation, rendering, and document workspace helpers.
//!
//! # Design
//!
//! These helpers evaluate `.ncl` files through `nickel-lang-core` and render
//! Rust structs as Nickel source.  Results are cached by source-text hash to
//! avoid re-evaluating unchanged documents across repeated decode calls.
//!
//! Each evaluation allocates its own scratch workspace via
//! `scratch_workspace_dir()` (a `mediapm_utils::temp::output_dir()` by
//! default); the `ManagedTempDir` guard removes it on both success and error paths,
//! so failed decodes never leak scratch files.
//!
//! # Cache discipline
//!
//! - `eval_cache`: (`source_hash`, version) → JSON value for migrated/decode results
//! - `version_cache`: `source_hash` → source schema version, so a document
//!   decoded several times probes its version once

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::{Mutex, OnceLock};

use blake3;
use nickel_lang_core::error::Error as NickelError;
use nickel_lang_core::eval::cache::CacheImpl;
use nickel_lang_core::program::{BuilderError, Program, ProgramBuilder};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::error::ConductorError;

use super::versions::contract_sources;
use super::versions::latest_version;
use super::versions::resolve_version_contract;

/// Cache key: (source hash, requested version).
type EvalCacheKey = (blake3::Hash, u32);

/// In-memory cache for `migrate_document_source_to_version` results.
fn eval_cache() -> &'static Mutex<HashMap<EvalCacheKey, Value>> {
    static CACHE: OnceLock<Mutex<HashMap<EvalCacheKey, Value>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// In-memory cache for `evaluate_source_version` results, keyed by source hash.
///
/// The version is a pure function of the source text, so a document decoded
/// several times per run (the generated document is) pays for its version probe
/// once instead of once per decode.
fn version_cache() -> &'static Mutex<HashMap<blake3::Hash, u32>> {
    static CACHE: OnceLock<Mutex<HashMap<blake3::Hash, u32>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Writes one Nickel source file into the temporary workspace.
pub(super) fn write_nickel_file(
    path: &Path,
    source: &str,
    operation: &str,
) -> Result<(), ConductorError> {
    fs::write(path, source).map_err(|source_err| ConductorError::Io {
        operation: operation.to_string(),
        path: path.to_path_buf(),
        source: source_err,
    })
}

/// Renders a Nickel interpreter error with file context for user-facing diagnostics.
fn nickel_eval_error(
    program: &Program<CacheImpl>,
    err: NickelError,
    context: &str,
) -> ConductorError {
    ConductorError::Workflow(format!(
        "{context}: {}",
        nickel_lang_core::error::report::report_as_str(
            &mut program.files(),
            err,
            nickel_lang_core::error::report::ColorOpt::Never,
        )
    ))
}

/// Evaluates one temporary Nickel main file and deserializes the fully exported result.
pub(super) fn evaluate_main_file_as<T>(main_file: &Path, context: &str) -> Result<T, ConductorError>
where
    T: DeserializeOwned,
{
    #[cfg(test)]
    NICKEL_EVALUATIONS.with(|count| count.set(count.get() + 1));
    let mut program: Program<CacheImpl> =
        ProgramBuilder::new().add_path(main_file.as_os_str()).build().map_err(|err| match err {
            BuilderError::Io { path: _, error } => ConductorError::Io {
                operation: "constructing Nickel program".to_string(),
                path: main_file.to_path_buf(),
                source: error,
            },
            BuilderError::NoInputs => ConductorError::Workflow(
                "constructing Nickel program: no inputs provided".to_string(),
            ),
        })?;

    let value =
        program.eval_full_for_export().map_err(|err| nickel_eval_error(&program, err, context))?;

    T::deserialize(value).map_err(|err| {
        ConductorError::Serialization(format!(
            "{context}: failed deserializing exported Nickel value: {err}"
        ))
    })
}

// Test-only per-thread workspace-root override consulted by
// `scratch_workspace_dir`; compiled out of non-test builds.
#[cfg(test)]
thread_local! {
    static WORKSPACE_ROOT_OVERRIDE: std::cell::RefCell<Option<std::path::PathBuf>> =
        const { std::cell::RefCell::new(None) };
}

// Test-only per-thread count of Nickel evaluations, so a test can assert a
// repeated decode was served from the caches instead of evaluating again. A
// thread-local, like the workspace override, keeps sibling lib-test threads
// from disturbing the count.
#[cfg(test)]
thread_local! {
    static NICKEL_EVALUATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Creates the per-evaluation scratch workspace directory.
///
/// Tests override the workspace root via the `WORKSPACE_ROOT_OVERRIDE`
/// thread-local to assert cleanup in a sibling-free directory: redirecting
/// the process-global `TMPDIR` is racy under plain `cargo test`, where
/// sibling lib-test threads create their own workspaces under the
/// redirected root.
fn scratch_workspace_dir() -> std::io::Result<mediapm_utils::temp::ManagedTempDir> {
    #[cfg(test)]
    {
        if let Some(root) = WORKSPACE_ROOT_OVERRIDE.with(|slot| slot.borrow().clone()) {
            return tempfile::Builder::new()
                .tempdir_in(root)
                .map(mediapm_utils::temp::ManagedTempDir::new);
        }
    }
    mediapm_utils::temp::output_dir()
}

/// Evaluates one document source through the embedded Nickel migration wrapper
/// into one requested persisted schema version.
///
/// Results are cached by (source text hash, requested version) to avoid
/// re-evaluating unchanged documents on repeated decode calls.
pub(crate) fn migrate_document_source_to_version<T>(
    source: &str,
    requested_version: u32,
    document_kind: &str,
) -> Result<T, ConductorError>
where
    T: DeserializeOwned + Serialize,
{
    let cache_key = (blake3::hash(source.as_bytes()), requested_version);
    {
        let cache = eval_cache();
        let guard = cache.lock().unwrap();
        if let Some(cached) = guard.get(&cache_key) {
            return serde_json::from_value(cached.clone()).map_err(|err| {
                ConductorError::Serialization(format!(
                    "failed deserializing cached {document_kind}: {err}"
                ))
            });
        }
    }

    let validator_name = format!("validate_document_v{requested_version}");
    let version_file_name = resolve_version_contract(requested_version, document_kind)?;

    // Per-decode scratch workspace: the `ManagedTempDir` guard removes the
    // directory on success AND on the `?` error paths below. The previous
    // explicit cleanup ran only on success, so a failed evaluation leaked
    // the scratch files.
    let workspace = scratch_workspace_dir().map_err(|source| ConductorError::Io {
        operation: "creating Nickel workspace for document migration".to_string(),
        path: std::env::temp_dir(),
        source,
    })?;

    for (name, content) in contract_sources() {
        let path = workspace.path().join(name);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|source_err| ConductorError::Io {
                operation: format!("creating contract dir for {name}"),
                path: parent.to_path_buf(),
                source: source_err,
            })?;
        }
        write_nickel_file(&path, content, &format!("writing temporary Nickel {name} helper"))?;
    }

    let input_path = workspace.path().join("document_input.ncl");
    let wrapper_path = workspace.path().join("decode_document.ncl");
    write_nickel_file(&input_path, source, "writing temporary Nickel input document")?;

    let wrapper_source = format!(
        r#"
let migration = import "config/mod.ncl" in
let version = import "{version_file_name}" in
let document = import "document_input.ncl" in
version.{validator_name} (migration.migrate_to {requested_version} document)
"#
    );
    write_nickel_file(&wrapper_path, &wrapper_source, "writing temporary Nickel decode wrapper")?;

    let result: T = evaluate_main_file_as(
        &wrapper_path,
        &format!("evaluating {document_kind} via Nickel migration wrapper"),
    )?;

    let json_value = serde_json::to_value(&result).map_err(|err| {
        ConductorError::Serialization(format!("failed caching evaluated {document_kind}: {err}"))
    })?;
    let cache = eval_cache();
    let mut guard = cache.lock().unwrap();
    guard.insert(cache_key, json_value);
    drop(guard);

    Ok(result)
}

/// Evaluates one document source through the embedded Nickel migration wrapper
/// into the latest supported schema version.
pub(super) fn evaluate_document_source<T>(
    source: &str,
    document_kind: &str,
) -> Result<T, ConductorError>
where
    T: DeserializeOwned + Serialize,
{
    migrate_document_source_to_version(source, latest_version(), document_kind)
}

/// Reads the `version` field from a raw Nickel document source without migration.
///
/// Used to detect the original schema version so version-specific Rust-side
/// migration post-passes can run before defaults/validation. The answer is
/// cached by source hash: one document source is decoded many times per run, and
/// the version probe is a full Nickel evaluation of its own.
pub(super) fn evaluate_source_version(source: &str) -> Result<u32, ConductorError> {
    let source_hash = blake3::hash(source.as_bytes());
    if let Some(version) = version_cache().lock().unwrap().get(&source_hash).copied() {
        return Ok(version);
    }

    let workspace = scratch_workspace_dir().map_err(|source_err| ConductorError::Io {
        operation: "creating Nickel workspace for version probe".to_string(),
        path: std::env::temp_dir(),
        source: source_err,
    })?;

    let input_path = workspace.path().join("document_input.ncl");
    let wrapper_path = workspace.path().join("read_version.ncl");
    write_nickel_file(&input_path, source, "writing temporary Nickel input document")?;
    let wrapper_source = r#"
let document = import "document_input.ncl" in
document.version
"#;
    write_nickel_file(&wrapper_path, wrapper_source, "writing temporary Nickel version wrapper")?;
    let version: u32 =
        evaluate_main_file_as(&wrapper_path, "reading configuration document version")?;
    version_cache().lock().unwrap().insert(source_hash, version);
    Ok(version)
}

/// Primes the decode caches for a generated-document source so a following
/// decode of these exact bytes performs no Nickel evaluation.
///
/// The source's declared version and its migrated latest-schema envelope are
/// stored under the source's content hash, matching what
/// [`evaluate_source_version`] and [`migrate_document_source_to_version`]
/// would record. The caches are pure memoization: priming a source that was
/// never written, or writing it later, changes no observable result.
pub(super) fn prime_decode_caches<T>(
    source: &str,
    version: u32,
    envelope: &T,
) -> Result<(), ConductorError>
where
    T: Serialize,
{
    let json_value = serde_json::to_value(envelope).map_err(|err| {
        ConductorError::Serialization(format!(
            "failed serializing conductor envelope for decode-cache priming: {err}"
        ))
    })?;
    let source_hash = blake3::hash(source.as_bytes());
    version_cache().lock().unwrap().insert(source_hash, version);
    eval_cache().lock().unwrap().insert((source_hash, version), json_value);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Test-owned scratch-workspace root for the current test, registered in
    /// [`WORKSPACE_ROOT_OVERRIDE`] for its whole lifetime and deregistered on
    /// drop (including panics). The thread-local override, unlike a
    /// process-global `TMPDIR` redirect, cannot be disturbed by sibling
    /// lib-test threads under plain `cargo test`.
    struct WorkspaceRootOverride(mediapm_utils::temp::ManagedTempDir);

    impl WorkspaceRootOverride {
        fn new() -> Self {
            let root = mediapm_utils::temp::output_dir().expect("isolated workspace root");
            WORKSPACE_ROOT_OVERRIDE
                .with(|slot| *slot.borrow_mut() = Some(root.path().to_path_buf()));
            Self(root)
        }
    }

    impl Drop for WorkspaceRootOverride {
        fn drop(&mut self) {
            WORKSPACE_ROOT_OVERRIDE.with(|slot| *slot.borrow_mut() = None);
        }
    }

    /// Counts directories directly under `root` (a leaked scratch workspace).
    fn child_dir_count(root: &tempfile::TempDir) -> usize {
        std::fs::read_dir(root.path())
            .expect("read isolated workspace root")
            .filter_map(Result::ok)
            .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
            .count()
    }

    const MINIMAL_V2_DOC: &str = "{ version = 2 }";

    /// A v3 document that names the staging decision on one tool.
    const V3_DOC_WITH_STAGING: &str = r#"{
        version = 3,
        tools = {
            "t" = {
                kind = "executable",
                name = "t",
                command = ["true"],
                runtime = {
                    payload_root = "/tmp/payloads/t",
                    payload_staging = "in_place",
                },
            },
        },
    }"#;

    /// A v3 document that names neither a staging strategy nor a payload root.
    ///
    /// The tool carries no content map, so the document stages nothing and the
    /// cross-field rule has nothing to ask of it. Its `runtime` record is empty
    /// rather than absent, so the two fields being missing is a statement about
    /// the contract instead of about a record nothing wrote.
    const V3_DOC_WITHOUT_STAGING: &str = r#"{
        version = 3,
        tools = {
            "t" = {
                kind = "executable",
                name = "t",
                command = ["true"],
                runtime = {},
            },
        },
    }"#;

    /// A v2 document that names the same tool with a payload.
    const V2_DOC_WITH_PAYLOAD: &str = r#"{
        version = 2,
        tools = {
            "t" = {
                kind = "executable",
                name = "t",
                command = ["true"],
                runtime = { content_map = { "tool" = "inline description" } },
            },
        },
    }"#;

    /// The migration that enters v3 records the behaviour a v2 document had,
    /// and the one that leaves v3 drops a decision v2 cannot express.
    #[test]
    fn migration_between_v2_and_v3_carries_the_staging_decision() {
        let upgraded = migrate_document_source_to_version::<Value>(
            V2_DOC_WITH_PAYLOAD,
            3,
            "configuration document",
        )
        .expect("v2 document must migrate to v3");
        assert_eq!(upgraded["version"].as_f64(), Some(3.0), "the upgrade stamps v3");
        assert_eq!(upgraded["tools"]["t"]["runtime"]["payload_staging"], "copy");
        assert_eq!(upgraded["tools"]["t"]["runtime"]["payload_root"], "");

        let downgraded = migrate_document_source_to_version::<Value>(
            V3_DOC_WITH_STAGING,
            2,
            "configuration document",
        )
        .expect("v3 document must migrate back to v2");
        assert_eq!(downgraded["version"].as_f64(), Some(2.0), "the downgrade stamps v2");
        let runtime = &downgraded["tools"]["t"]["runtime"];
        assert!(
            runtime.get("payload_staging").is_none() && runtime.get("payload_root").is_none(),
            "v2 cannot express the staging decision, so the downgrade drops it: {runtime}"
        );
    }

    /// A v3 document that names its staging decision keeps the name it chose.
    #[test]
    fn a_v3_document_naming_in_place_keeps_that_strategy() {
        let decoded = migrate_document_source_to_version::<Value>(
            V3_DOC_WITH_STAGING,
            3,
            "configuration document",
        )
        .expect("v3 document must decode");
        assert_eq!(decoded["version"].as_f64(), Some(3.0), "the document keeps its version");
        assert_eq!(decoded["tools"]["t"]["runtime"]["payload_staging"], "in_place");
    }

    /// Both staging fields are optional in the contract, so a document that
    /// names neither evaluates without them.
    ///
    /// This is the half the resolved types cannot show: the contract has to
    /// accept the absence before the Rust default can apply to it. The tool
    /// carries no content map, which is the case the cross-field rule exempts.
    #[test]
    fn a_v3_document_naming_no_staging_decision_evaluates_without_one() {
        let decoded = migrate_document_source_to_version::<Value>(
            V3_DOC_WITHOUT_STAGING,
            3,
            "configuration document",
        )
        .expect("a v3 document that stages nothing must decode");
        let runtime = &decoded["tools"]["t"]["runtime"];
        assert!(
            runtime.get("payload_staging").is_none() && runtime.get("payload_root").is_none(),
            "the contract must treat both fields as optional: {runtime}"
        );
    }
    // Syntax-broken document: fails evaluation after the scratch workspace
    // exists, exercising the `?` error path that previously leaked the
    // workspace directory.
    const BROKEN_DOC: &str = "{ version = 2";

    /// Runs `body` with the scratch-workspace root isolated to a fresh,
    /// test-owned directory, asserting no workspace directory remains
    /// afterwards. Only the decode under test can create directories under
    /// the root, so the count is deterministic under every runner.
    fn assert_no_output_dir_leak(body: impl FnOnce()) {
        let root = WorkspaceRootOverride::new();
        assert_eq!(child_dir_count(&root.0), 0, "fresh isolated root must start empty");
        body();
        assert_eq!(
            child_dir_count(&root.0),
            0,
            "decode must remove its scratch workspace on both success and error"
        );
    }

    #[test]
    fn decode_success_leaves_no_output_dir() {
        assert_no_output_dir_leak(|| {
            let decoded = migrate_document_source_to_version::<Value>(
                MINIMAL_V2_DOC,
                2,
                "configuration document",
            );
            assert!(decoded.is_ok(), "minimal v2 doc must decode: {decoded:?}");
        });
    }

    #[test]
    fn decode_error_leaves_no_output_dir() {
        assert_no_output_dir_leak(|| {
            let decoded = migrate_document_source_to_version::<Value>(
                BROKEN_DOC,
                2,
                "configuration document",
            );
            assert!(decoded.is_err(), "syntax-broken doc must fail decode");
        });
    }

    /// A repeated version probe of one source evaluates Nickel once.
    ///
    /// The source is unique to this test, so the process-wide caches start
    /// empty for it and the count is the probe's own work, not another test's.
    #[test]
    fn a_repeated_version_probe_evaluates_once() {
        let _root = WorkspaceRootOverride::new();
        let source = "{ version = 9 } # version-probe-cache-test";
        let evaluations = || NICKEL_EVALUATIONS.with(std::cell::Cell::get);

        let before = evaluations();
        let first = evaluate_source_version(source).expect("first version probe");
        let after_first = evaluations();
        let second = evaluate_source_version(source).expect("second version probe");
        let after_second = evaluations();

        assert_eq!(first, 9, "the probe reads the source's version");
        assert_eq!(second, first, "the cached probe answers the same version");
        assert_eq!(after_first - before, 1, "the first probe is one evaluation");
        assert_eq!(
            after_second, after_first,
            "the second probe is served from the version cache, not evaluated again"
        );
    }

    /// A decode after priming performs no Nickel evaluation and returns the same
    /// document as a cold decode.
    #[test]
    fn primed_decode_performs_no_nickel_evaluation_and_matches_cold_decode() {
        let _root = WorkspaceRootOverride::new();
        let evaluations = || NICKEL_EVALUATIONS.with(std::cell::Cell::get);
        let version = super::super::versions::latest_version();

        // Cold decode of a unique source establishes the expected envelope.
        let cold_source = format!("{{ version = {version} }} # prime-decode-cold");
        let before_cold = evaluations();
        let cold_version =
            evaluate_source_version(&cold_source).expect("cold version probe must succeed");
        let cold: Value =
            migrate_document_source_to_version(&cold_source, version, "configuration document")
                .expect("cold decode must succeed");
        let cold_evaluations = evaluations() - before_cold;
        assert_eq!(cold_version, version, "cold probe reads the source version");
        assert!(
            cold_evaluations >= 2,
            "cold decode must evaluate Nickel for the version probe and migration: {cold_evaluations}"
        );

        // Prime a different unique source with the cold envelope, then decode it.
        let primed_source = format!("{{ version = {version} }} # prime-decode-primed");
        prime_decode_caches(&primed_source, version, &cold).expect("priming must succeed");

        let before_primed = evaluations();
        let primed_version =
            evaluate_source_version(&primed_source).expect("primed version probe must succeed");
        let primed: Value =
            migrate_document_source_to_version(&primed_source, version, "configuration document")
                .expect("primed decode must succeed");
        let primed_evaluations = evaluations() - before_primed;

        assert_eq!(primed_version, version, "primed probe returns the source version");
        assert_eq!(primed, cold, "primed decode must equal the cold decode");
        assert_eq!(primed_evaluations, 0, "a primed decode must perform no Nickel evaluation");
    }

    /// The generated-document encode path primes the decode caches for the exact
    /// bytes it returns.
    #[test]
    fn encode_generated_document_primes_decode_caches_for_exact_bytes() {
        let evaluations = || NICKEL_EVALUATIONS.with(std::cell::Cell::get);
        let document = crate::config::NickelDocument {
            runtime: mediapm_utils::value::Resolved::Explicit(
                crate::config::ConductorRuntimeConfig {
                    paths: crate::config::RuntimePathsConfig {
                        conductor_step_outputs_dir: mediapm_utils::Value::Resolved::Explicit(
                            std::path::PathBuf::from("outputs-prime-test"),
                        ),
                        ..crate::config::RuntimePathsConfig::default()
                    },
                    ..crate::config::ConductorRuntimeConfig::default()
                },
            ),
            ..crate::config::NickelDocument::default()
        };

        let bytes =
            super::super::versions::encode_generated_document(document).expect("encode generated");
        let before = evaluations();
        let decoded = super::super::versions::decode_document(&bytes).expect("decode primed bytes");
        let evals = evaluations() - before;

        assert_eq!(evals, 0, "decode after generated-doc encode must perform no Nickel evaluation");
        assert_eq!(
            *decoded.runtime.value().paths.conductor_step_outputs_dir.value(),
            std::path::PathBuf::from("outputs-prime-test"),
            "primed decode must return the encoded document"
        );
    }
}

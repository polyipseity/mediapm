//! Prints the default generated `conductor.generated.ncl` document.
//!
//! The generated conductor document is machine-owned, so it states every
//! conductor-owned runtime setting in full, defaults included, through the same
//! explicit encoder the conductor's writer uses ([`encode_generated_document`]).
//! This example writes that default into an isolated workspace and prints the
//! file.

#[expect(
    dead_code,
    reason = "the shared support module carries helpers only some conductor examples use"
)]
mod support;

#[cfg(test)]
#[path = "support/env_restore.rs"]
mod env_restore;

use std::fs;
use std::path::{Path, PathBuf};

use mediapm_conductor::{NickelDocument, encode_generated_document};
use mediapm_utils::report::{format_example_end, format_example_section, format_example_start};
use support::{ExampleResult, ExampleRoots, example_args};

/// Identity this example's framing rules carry.
const EXAMPLE_NAME: &str = "conductor_explicit_conductor_generated_ncl";
/// File name of the document this example generates.
const DOCUMENT_NAME: &str = "conductor.generated.ncl";

/// Wipes only a workspace this invocation created. A caller-supplied root is
/// created when missing but is otherwise left intact.
fn reset_output_root(roots: &ExampleRoots) -> ExampleResult<()> {
    let root = &roots.workspace_root;
    if roots.owns_workspace() && root.exists() {
        mediapm_utils::temp::remove_dir_all_with_retry(root)?;
    }
    fs::create_dir_all(root)?;
    Ok(())
}

/// Writes the explicit default conductor document into the workspace and
/// returns its text.
fn generate_document(roots: &ExampleRoots) -> ExampleResult<String> {
    reset_output_root(roots)?;
    let path = roots.workspace_root.join(DOCUMENT_NAME);
    let mut document = NickelDocument::default();
    document.runtime.value_mut().paths.conductor_step_outputs_dir =
        mediapm_utils::value::Resolved::Explicit(default_step_outputs());
    fs::write(&path, encode_generated_document(document)?)?;
    Ok(fs::read_to_string(path)?)
}

/// The step-outputs spelling this example states in the document.
///
/// Production resolves an omitted setting to `<conductor dir>/outputs` and
/// records it relative to the directory the run resolves it against (the
/// outermost config document's directory). This example assumes the conductor
/// dir and the outermost config dir are the workspace root, so the relative
/// spelling is exactly `outputs`; its test ties that spelling back to the
/// conductor's own resolution.
fn default_step_outputs() -> PathBuf {
    PathBuf::from("outputs")
}

fn main() -> ExampleResult<()> {
    let roots =
        ExampleRoots::resolve_without_auth(&example_args(), Path::new(env!("CARGO_MANIFEST_DIR")))?;

    println!("{}", format_example_start(EXAMPLE_NAME));
    println!("{}", format_example_section("start", [format!("document: {DOCUMENT_NAME}")]));

    let document = generate_document(&roots)?;
    print!("{document}");

    println!(
        "{}",
        format_example_section("result", [format!("document: {DOCUMENT_NAME} written")])
    );
    println!("{}", format_example_end(EXAMPLE_NAME));
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use mediapm_conductor::instance_key_secret::ResolvedSecretMode;
    use mediapm_conductor::{
        Conductor, NickelDocument, RuntimeStoragePaths, decode_document, encode_generated_document,
        resolve_step_outputs_root,
    };
    use mediapm_example_support::{CACHE_ROOT_ENV, ExampleArgs, ExampleRoots, OUTPUT_ROOT_ENV};
    use mediapm_utils::generated::GENERATED_FILE_BANNER;

    use crate::env_restore::EnvVarRestore;

    use super::{DOCUMENT_NAME, generate_document};

    /// Roots for a test: the root overrides are cleared by the caller, so the
    /// shared resolver falls through to its temp defaults.
    fn test_roots() -> ExampleRoots {
        ExampleRoots::resolve_without_auth(
            &ExampleArgs::default(),
            Path::new(env!("CARGO_MANIFEST_DIR")),
        )
        .expect("resolve test roots")
    }

    /// The written document is the explicit encoding: the standalone
    /// step-outputs spelling resolves to the root the conductor derives, and
    /// re-encoding the decoded document reproduces the source bytes, which no
    /// omitted group could survive.
    #[test]
    fn generated_document_states_the_full_runtime() {
        let _lock = mediapm_test_support::lock_process_env();
        let _output = EnvVarRestore::unset(OUTPUT_ROOT_ENV);
        let _cache = EnvVarRestore::unset(CACHE_ROOT_ENV);
        let roots = test_roots();

        let text = generate_document(&roots).expect("generate document");
        assert!(
            roots.workspace_root.join(DOCUMENT_NAME).is_file(),
            "the document is written to the workspace"
        );
        assert!(
            text.starts_with(GENERATED_FILE_BANNER),
            "a generated document opens with the machine-owned banner: {text}"
        );

        let decoded = decode_document(text.as_bytes()).expect("the generated document decodes");
        let conductor = Conductor::new(
            RuntimeStoragePaths::new(&roots.workspace_root),
            mediapm_cas::new_in_memory_cas(),
            ResolvedSecretMode::Unkeyed,
            None,
        );
        let step_outputs_root = conductor.step_outputs_root().expect("step outputs root resolves");
        assert_eq!(
            step_outputs_root,
            roots.workspace_root.join("outputs"),
            "an omitted step-outputs setting keeps <conductor dir>/outputs",
        );
        assert_eq!(
            resolve_step_outputs_root(
                decoded.runtime.value().paths.conductor_step_outputs_dir.value().as_path(),
                &roots.workspace_root,
                step_outputs_root.clone(),
            ),
            step_outputs_root,
            "the standalone spelling resolves against the outermost config dir to the root the conductor derives",
        );

        let mut expected_runtime = NickelDocument::default().runtime;
        expected_runtime.paths.conductor_step_outputs_dir =
            decoded.runtime.value().paths.conductor_step_outputs_dir.clone();
        // Generated documents explicitize every effective value, so decoded origins
        // are Explicit while the default is Default; compare the effective values.
        assert_eq!(
            serde_json::to_value(&decoded.runtime).expect("serialize decoded runtime"),
            serde_json::to_value(&expected_runtime).expect("serialize expected runtime"),
            "every other runtime value is the default",
        );

        assert_eq!(
            encode_generated_document(decoded).expect("re-encode"),
            text.as_bytes(),
            "the explicit encoding is stable: an omitted group would decode to its default and reappear here",
        );
    }

    /// Ensures the documented example entry point runs end to end via `main()`.
    #[test]
    fn main_is_exercised() {
        let _lock = mediapm_test_support::lock_process_env();
        let _output = EnvVarRestore::unset(OUTPUT_ROOT_ENV);
        let _cache = EnvVarRestore::unset(CACHE_ROOT_ENV);
        super::main().expect("example main should run to completion");
    }
}

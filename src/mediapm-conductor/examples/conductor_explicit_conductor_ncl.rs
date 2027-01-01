//! Prints the minimal `conductor.ncl` user document.
//!
//! The conductor user document is intent, not machine state. A missing file is
//! created as the minimal schema-valid document, `{ version = <latest> }`
//! ([`encode_user_document`]), because an all-explicit user footing would
//! outrank the generated document in the ranked merge for values the owner
//! never chose. This example writes that default into an isolated workspace and
//! prints the file.

#[expect(
    dead_code,
    reason = "the shared support module carries helpers only some conductor examples use"
)]
mod support;

#[cfg(test)]
#[path = "support/env_restore.rs"]
mod env_restore;

use std::fs;
use std::path::Path;

use mediapm_conductor::config::versions::encode_user_document;
use mediapm_utils::report::{format_example_end, format_example_section, format_example_start};
use support::{ExampleResult, ExampleRoots, example_args};

/// Identity this example's framing rules carry.
const EXAMPLE_NAME: &str = "conductor_explicit_conductor_ncl";
/// File name of the document this example generates.
const DOCUMENT_NAME: &str = "conductor.ncl";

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

/// Writes the minimal conductor user document into the workspace and returns
/// its text.
fn generate_document(roots: &ExampleRoots) -> ExampleResult<String> {
    reset_output_root(roots)?;
    let path = roots.workspace_root.join(DOCUMENT_NAME);
    fs::write(&path, encode_user_document()?)?;
    Ok(fs::read_to_string(path)?)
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

    use mediapm_conductor::{NickelDocument, decode_document};
    use mediapm_example_support::{CACHE_ROOT_ENV, ExampleArgs, ExampleRoots, OUTPUT_ROOT_ENV};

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

    /// The written document states only the version marker: the minimal form
    /// is the documented exception to the all-explicit ruling.
    #[test]
    fn generated_document_states_only_the_version() {
        let _lock = mediapm_test_support::lock_process_env();
        let _output = EnvVarRestore::unset(OUTPUT_ROOT_ENV);
        let _cache = EnvVarRestore::unset(CACHE_ROOT_ENV);
        let roots = test_roots();

        let text = generate_document(&roots).expect("generate document");
        assert!(
            roots.workspace_root.join(DOCUMENT_NAME).is_file(),
            "the document is written to the workspace"
        );

        let decoded =
            decode_document(text.as_bytes()).expect("the minimal document satisfies the contract");
        assert_eq!(decoded.runtime, NickelDocument::default().runtime);
        assert!(
            decoded.tools.value().is_empty()
                && decoded.workflows.value().is_empty()
                && decoded.external_data.value().is_empty(),
            "the minimal document declares no payload"
        );
        assert!(
            !text.starts_with("# @generated"),
            "a user document is not machine-owned and carries no banner: {text}"
        );
        assert!(
            !text.contains("runtime"),
            "the minimal user document states no runtime block: {text}"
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

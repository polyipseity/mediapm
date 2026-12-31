//! Prints the default generated `mediapm.conductor.generated.ncl` document.
//!
//! The generated conductor document is machine-owned, so it states every
//! conductor-owned runtime setting in full, defaults included, through the same
//! explicit encoder the sync writer uses. This example writes that default into
//! an isolated workspace and prints the file.

use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

use clap::Parser;
use mediapm::{MediaPmDocument, config::versions::explicit_document, example_isolation};
use mediapm_conductor::{NickelDocument, encode_document_explicit};
use mediapm_example_support::{ExampleArgs, ExampleRoots};
use mediapm_utils::report::{format_example_end, format_example_section, format_example_start};

/// Identity this example's framing rules carry.
const EXAMPLE_NAME: &str = "mediapm_explicit_conductor_generated_ncl";
/// File name of the document this example generates.
const DOCUMENT_NAME: &str = "mediapm.conductor.generated.ncl";

type ExampleResult<T> = Result<T, Box<dyn Error>>;

/// This example's whole command line: the shared invocation flags and no
/// route of its own.
#[derive(Debug, Default, Parser)]
#[command(
    name = EXAMPLE_NAME,
    about = "Print the default generated mediapm.conductor.generated.ncl document"
)]
struct ExplicitConductorGeneratedNclCli {
    /// Roots and retention, shared by every example.
    #[command(flatten)]
    example: ExampleArgs,
}

/// Wipes only a workspace this invocation created. A caller-supplied root is
/// created when missing but is otherwise left intact.
fn reset_output_root(roots: &ExampleRoots) -> ExampleResult<()> {
    let root = &roots.workspace_root;
    if roots.owns_workspace() && root.exists() {
        example_isolation::remove_dir_all_with_retry(root)?;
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
        mediapm_utils::Value::Resolved::Explicit(default_step_outputs(&roots.workspace_root)?);
    fs::write(&path, encode_document_explicit(document)?)?;
    Ok(fs::read_to_string(path)?)
}

/// The step-outputs path the first sync stamps into the generated document.
///
/// An omitted setting means `<conductor dir>/outputs`, and the sync writer
/// resolves it to the explicit path it stands for before encoding, so the
/// example must not leave the omitted sentinel behind. Mediapm's explicit
/// document is that same production resolution: it spells the conductor-owned
/// path relative to the conductor config directory, which is the workspace root
/// here.
fn default_step_outputs(workspace_root: &Path) -> ExampleResult<PathBuf> {
    let explicit = explicit_document(&MediaPmDocument::default(), workspace_root)?;
    let step_outputs = explicit
        .runtime_value()
        .paths_value()
        .conductor_step_outputs_dir
        .as_stated()
        .cloned()
        .ok_or("explicit document missing conductor_step_outputs_dir")?;
    Ok(PathBuf::from(step_outputs))
}

fn main() -> ExampleResult<()> {
    // Under `cargo test` argv belongs to the harness; the parser is tested
    // directly and the embedded test passes defaults through the env roots.
    let cli = if cfg!(test) {
        ExplicitConductorGeneratedNclCli::default()
    } else {
        ExplicitConductorGeneratedNclCli::parse()
    };
    let roots =
        ExampleRoots::resolve_without_auth(&cli.example, Path::new(env!("CARGO_MANIFEST_DIR")))?;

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

    use mediapm::config::nickel_io::evaluate_nickel_source_to_json;
    use mediapm::example_isolation::IsolatedExampleRoots;
    use mediapm_conductor::{decode_document, encode_document_explicit};
    use mediapm_example_support::{ExampleArgs, ExampleRoots};

    use super::{DOCUMENT_NAME, generate_document};

    /// Roots for a test: the env overrides installed by `IsolatedExampleRoots`
    /// are read by the shared resolver, so no test argv is parsed.
    fn test_roots() -> ExampleRoots {
        ExampleRoots::resolve_without_auth(
            &ExampleArgs::default(),
            Path::new(env!("CARGO_MANIFEST_DIR")),
        )
        .expect("resolve test roots")
    }

    /// The written document is the explicit encoding: it decodes to the default
    /// document and re-encodes to the same bytes, and the runtime block states
    /// every conductor-owned group rather than omitting defaults.
    #[test]
    fn generated_document_states_the_full_runtime() {
        let _isolated = IsolatedExampleRoots::output_only();
        let roots = test_roots();

        let text = generate_document(&roots).expect("generate document");
        let path = roots.workspace_root.join(DOCUMENT_NAME);

        let decoded = decode_document(text.as_bytes()).expect("the generated document decodes");
        assert_eq!(
            decoded.runtime.paths.conductor_step_outputs_dir.value().as_path(),
            Path::new(".mediapm/outputs"),
            "the omitted sentinel is resolved to the default path the first sync stamps",
        );
        assert_eq!(
            encode_document_explicit(decoded).expect("re-encode"),
            text.as_bytes(),
            "the explicit encoding is stable",
        );

        let value = evaluate_nickel_source_to_json(&path).expect("the document evaluates");
        let runtime = value["runtime"].as_object().expect("runtime is an object");
        for group in ["cas", "conductor", "paths"] {
            assert!(runtime.contains_key(group), "runtime.{group} must be stated: {runtime:?}");
        }
        let conductor = runtime["conductor"].as_object().expect("runtime.conductor is an object");
        for group in ["environment", "instance_key_secret", "provisioned_tools", "step_outputs"] {
            assert!(
                conductor.contains_key(group),
                "runtime.conductor.{group} must be stated: {conductor:?}"
            );
        }
    }

    /// Ensures the documented example entry point runs end to end via `main()`.
    #[test]
    fn main_is_exercised() {
        let _isolated = IsolatedExampleRoots::output_only();
        super::main().expect("example main should run to completion");
    }
}

//! Prints the minimal generated `mediapm.conductor.ncl` document.
//!
//! The conductor user document is intent, not machine state. A missing file is
//! created as the minimal schema-valid document, `{ version = <latest> }`,
//! because an all-explicit user footing would outrank the generated document in
//! the ranked merge for values the owner never chose. This example writes that
//! default into an isolated workspace and prints the file.

use std::error::Error;
use std::fs;
use std::path::Path;

use clap::Parser;
use mediapm::example_isolation;
use mediapm_conductor::config::versions::encode_user_document;
use mediapm_example_support::{ExampleArgs, ExampleRoots};
use mediapm_utils::report::{format_example_end, format_example_section, format_example_start};

/// Identity this example's framing rules carry.
const EXAMPLE_NAME: &str = "mediapm_explicit_conductor_ncl";
/// File name of the document this example generates.
const DOCUMENT_NAME: &str = "mediapm.conductor.ncl";

type ExampleResult<T> = Result<T, Box<dyn Error>>;

/// This example's whole command line: the shared invocation flags and no
/// route of its own.
#[derive(Debug, Default, Parser)]
#[command(
    name = EXAMPLE_NAME,
    about = "Print the minimal generated mediapm.conductor.ncl document"
)]
struct ExplicitConductorNclCli {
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

/// Writes the minimal conductor user document into the workspace and returns
/// its text.
fn generate_document(roots: &ExampleRoots) -> ExampleResult<String> {
    reset_output_root(roots)?;
    let path = roots.workspace_root.join(DOCUMENT_NAME);
    fs::write(&path, encode_user_document()?)?;
    Ok(fs::read_to_string(path)?)
}

fn main() -> ExampleResult<()> {
    // Under `cargo test` argv belongs to the harness; the parser is tested
    // directly and the embedded test passes defaults through the env roots.
    let cli = if cfg!(test) {
        ExplicitConductorNclCli::default()
    } else {
        ExplicitConductorNclCli::parse()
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

    /// The written document states only the version marker: the minimal form
    /// is the documented exception to the all-explicit ruling.
    #[test]
    fn generated_document_states_only_the_version() {
        let _isolated = IsolatedExampleRoots::output_only();
        let roots = test_roots();

        let text = generate_document(&roots).expect("generate document");
        let path = roots.workspace_root.join(DOCUMENT_NAME);

        let value = evaluate_nickel_source_to_json(&path).expect("the minimal document evaluates");
        let object = value.as_object().expect("the document is a record");
        assert_eq!(
            object.keys().collect::<Vec<_>>(),
            vec!["version"],
            "only the version marker is stated: {text}"
        );
        assert!(
            !text.contains("runtime"),
            "the minimal user document states no runtime block: {text}"
        );
    }

    /// Ensures the documented example entry point runs end to end via `main()`.
    #[test]
    fn main_is_exercised() {
        let _isolated = IsolatedExampleRoots::output_only();
        super::main().expect("example main should run to completion");
    }
}

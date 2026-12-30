//! Prints the default generated `mediapm.ncl` document.
//!
//! A missing `mediapm.ncl` is created as the all-explicit document: every
//! schema value is stated, defaults included, and every path is spelled
//! relative to the document's directory. This example writes that default into
//! an isolated workspace through the production save path and prints the file,
//! so the output is exactly what a first run creates.

use std::error::Error;
use std::fs;
use std::path::Path;

use clap::Parser;
use mediapm::{MediaPmDocument, example_isolation, save_mediapm_document};
use mediapm_example_support::{ExampleArgs, ExampleRoots};
use mediapm_utils::report::{format_example_end, format_example_section, format_example_start};

/// Identity this example's framing rules carry.
const EXAMPLE_NAME: &str = "mediapm_explicit_mediapm_ncl";
/// File name of the document this example generates.
const DOCUMENT_NAME: &str = "mediapm.ncl";

type ExampleResult<T> = Result<T, Box<dyn Error>>;

/// This example's whole command line: the shared invocation flags and no
/// route of its own.
#[derive(Debug, Default, Parser)]
#[command(name = EXAMPLE_NAME, about = "Print the default generated mediapm.ncl document")]
struct ExplicitMediapmNclCli {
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

/// Writes the default `mediapm.ncl` into the workspace and returns its text.
fn generate_document(roots: &ExampleRoots) -> ExampleResult<String> {
    reset_output_root(roots)?;
    let path = roots.workspace_root.join(DOCUMENT_NAME);
    let document = mediapm::config::versions::explicit_document(
        &MediaPmDocument::default(),
        &roots.workspace_root,
    )
    .map_err(|e| format!("explicitize default document: {e}"))?;
    save_mediapm_document(&path, &document)?;
    Ok(fs::read_to_string(path)?)
}

fn main() -> ExampleResult<()> {
    // Under `cargo test` argv belongs to the harness; the parser is tested
    // directly and the embedded test passes defaults through the env roots.
    let cli =
        if cfg!(test) { ExplicitMediapmNclCli::default() } else { ExplicitMediapmNclCli::parse() };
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

    use mediapm::example_isolation::IsolatedExampleRoots;
    use mediapm::{MediaPmDocument, config::versions::explicit_document, load_mediapm_document};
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

    /// The written document is the all-explicit default and reloads unchanged.
    #[test]
    fn generated_document_is_the_explicit_default() {
        let _isolated = IsolatedExampleRoots::output_only();
        let roots = test_roots();

        let text = generate_document(&roots).expect("generate document");
        let path = roots.workspace_root.join(DOCUMENT_NAME);

        let explicit = explicit_document(&MediaPmDocument::default(), &roots.workspace_root)
            .expect("build the explicit default");
        let expected =
            mediapm_utils::nickel::render_document_as_nickel(&explicit, "mediapm document")
                .expect("render the explicit default");
        assert_eq!(
            text.as_bytes(),
            expected.as_slice(),
            "the written mediapm.ncl must be the explicit default"
        );
        load_mediapm_document(&path).expect("the written document reloads");
        assert!(text.ends_with('\n'), "the Nickel document ends with a newline");
    }

    /// Ensures the documented example entry point runs end to end via `main()`.
    #[test]
    fn main_is_exercised() {
        let _isolated = IsolatedExampleRoots::output_only();
        super::main().expect("example main should run to completion");
    }
}

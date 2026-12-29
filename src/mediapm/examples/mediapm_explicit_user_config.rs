//! Prints the default generated user config JSON document.
//!
//! The user config lives at `<user config dir>/config.json` (version 1
//! today). A missing file is generated atomically with every value explicit, so
//! a reader sees the whole surface rather than a partial document whose meaning
//! depends on defaults. This example writes that default under an isolated
//! config directory inside its workspace and prints the file; it never touches
//! the real OS config directory.

use std::error::Error;
use std::fs;
use std::path::Path;

use clap::Parser;
use mediapm::config::user_config::{UserConfig, save_user_config_at, user_config_path_in};
use mediapm_example_support::{ExampleArgs, ExampleRoots};
use mediapm_utils::report::{format_example_end, format_example_section, format_example_start};

/// Identity this example's framing rules carry.
const EXAMPLE_NAME: &str = "mediapm_explicit_user_config";
/// Document name under the user config dir.
const DOCUMENT_NAME: &str = "config.json";
/// Isolated stand-in for the user config directory.
const ISOLATED_CONFIG_DIR: &str = "config";

type ExampleResult<T> = Result<T, Box<dyn Error>>;

/// This example's whole command line: the shared invocation flags and no
/// route of its own.
#[derive(Debug, Default, Parser)]
#[command(name = EXAMPLE_NAME, about = "Print the default generated user config JSON document")]
struct ExplicitUserConfigCli {
    /// Roots and retention, shared by every example.
    #[command(flatten)]
    example: ExampleArgs,
}

/// Wipes only a workspace this invocation created. A caller-supplied root is
/// created when missing but is otherwise left intact.
fn reset_output_root(roots: &ExampleRoots) -> ExampleResult<()> {
    let root = &roots.workspace_root;
    if roots.owns_workspace() && root.exists() {
        mediapm::example_isolation::remove_dir_all_with_retry(root)?;
    }
    fs::create_dir_all(root)?;
    Ok(())
}

/// Writes the default user config under the isolated config directory and
/// returns its text.
fn generate_document(roots: &ExampleRoots) -> ExampleResult<String> {
    reset_output_root(roots)?;
    let config_dir = roots.workspace_root.join(ISOLATED_CONFIG_DIR);
    let path = user_config_path_in(&config_dir);
    save_user_config_at(&path, &UserConfig::default())?;
    Ok(fs::read_to_string(path)?)
}

fn main() -> ExampleResult<()> {
    // Under `cargo test` argv belongs to the harness; the parser is tested
    // directly and the embedded test passes defaults through the env roots.
    let cli =
        if cfg!(test) { ExplicitUserConfigCli::default() } else { ExplicitUserConfigCli::parse() };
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

    use mediapm::config::user_config::{UserConfig, load_user_config_at, user_config_path_in};
    use mediapm::example_isolation::IsolatedExampleRoots;
    use mediapm_example_support::{ExampleArgs, ExampleRoots};

    use super::{DOCUMENT_NAME, ISOLATED_CONFIG_DIR, generate_document};

    /// Roots for a test: the env overrides installed by `IsolatedExampleRoots`
    /// are read by the shared resolver, so no test argv is parsed.
    fn test_roots() -> ExampleRoots {
        ExampleRoots::resolve_without_auth(
            &ExampleArgs::default(),
            Path::new(env!("CARGO_MANIFEST_DIR")),
        )
        .expect("resolve test roots")
    }

    /// The written document is version 1 JSON stating every user setting
    /// explicitly, and it round-trips through the strict loader.
    #[test]
    fn generated_document_states_every_user_setting() {
        let _isolated = IsolatedExampleRoots::output_only();
        let roots = test_roots();

        let text = generate_document(&roots).expect("generate document");
        let config_dir = roots.workspace_root.join(ISOLATED_CONFIG_DIR);
        let path = config_dir.join(DOCUMENT_NAME);
        assert_eq!(path, user_config_path_in(&config_dir));

        let value: serde_json::Value =
            serde_json::from_str(&text).expect("the generated user config is JSON");
        assert_eq!(value["version"], 1, "the document names its integer version");
        for key in [
            "user_cache_entry_ttl_seconds",
            "user_tool_content_cache_ttl_seconds",
            "user_tool_metadata_cache_ttl_seconds",
            "user_cache_prune_interval_seconds",
        ] {
            assert!(value.get(key).is_some(), "{key} must be stated explicitly: {text}");
        }
        assert_eq!(value["$schema"], "schemas/user-config/v1.schema.json");
        assert!(
            config_dir.join("schemas/user-config/v1.schema.json").is_file(),
            "user-config schema must be exported under isolated user config dir"
        );
        assert!(
            !config_dir.join("config.v1.schema.json").exists(),
            "no adjacent schema file must be written"
        );
        assert_eq!(
            load_user_config_at(&path).expect("reload the generated document"),
            UserConfig::default(),
        );
    }

    /// Ensures the documented example entry point runs end to end via `main()`.
    #[test]
    fn main_is_exercised() {
        let _isolated = IsolatedExampleRoots::output_only();
        super::main().expect("example main should run to completion");
    }
}

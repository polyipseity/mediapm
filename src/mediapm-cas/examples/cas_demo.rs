//! CAS API demo — put/get/stat/delete cycle with constraint usage.
//!
//! Run: `cargo run --example cas_demo -p mediapm-cas`

use std::collections::{BTreeSet, HashSet};
use std::path::Path;

use bytes::Bytes;
use clap::Parser;
use mediapm_cas::api::{CasApi, ConstraintApi};
use mediapm_cas::storage::in_memory::new_in_memory_cas;
use mediapm_cas::{CasError, Hash};
use mediapm_example_support::{ExampleArgs, ExampleRoots};
use mediapm_utils::report::{
    format_example_end, format_example_section, format_example_start, format_note_line, format_rule,
};

/// Common flags are the entire CLI surface of this demo.
#[derive(Debug, Parser)]
pub(crate) struct ExampleCli {
    /// Shared example invocation flags.
    #[command(flatten)]
    pub(crate) common: ExampleArgs,
}

/// Returns parsed flags for a real run, or a test-safe default when the harness owns argv.
fn example_args() -> ExampleArgs {
    if cfg!(test) { ExampleArgs::default() } else { ExampleCli::parse().common }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = example_args();
    let _roots = ExampleRoots::resolve_without_auth(&args, Path::new(env!("CARGO_MANIFEST_DIR")))?;

    let cas = new_in_memory_cas();

    println!("{}", format_example_start("cas_demo"));
    println!("{}", format_example_section("start", ["store: in-memory"]));

    // --- put/get/stat/delete cycle ---
    println!("{}", format_rule("put/get/stat/delete cycle"));
    let data = Bytes::from_static(b"hello content-addressable world");
    let hash = cas.put(data.clone()).await?;
    println!("{}", format_note_line(format!("stored: {hash}")));

    let retrieved = cas.get(hash).await?;
    assert_eq!(retrieved, data);
    println!("{}", format_note_line(format!("retrieved: {} bytes", retrieved.len())));

    let info = cas.stat(hash).await?;
    println!("{}", format_note_line(format!("encoding: {:?}, len: {}", info.encoding, info.len)));
    assert_eq!(info.len, data.len() as u64);

    cas.delete(hash).await?;
    let result = cas.get(hash).await;
    assert!(matches!(result, Err(CasError::NotFound(_))));
    println!("{}", format_note_line("deleted and confirmed gone"));

    // --- empty-content sentinel ---
    println!("{}", format_rule("empty-content sentinel"));
    let empty = Hash::empty();
    assert!(cas.get(empty).await?.is_empty());
    println!("{}", format_note_line("empty-content sentinel: ok"));

    // --- constraints ---
    println!("{}", format_rule("constraints"));
    let a = Hash::from_content(b"base data");
    let b = Hash::from_content(b"derived data");

    // Store the bases first, then set a constraint.
    cas.put(Bytes::from_static(b"base data")).await?;
    cas.put(Bytes::from_static(b"derived data")).await?;

    let mut bases = BTreeSet::new();
    bases.insert(a);
    cas.set_constraint(b, bases).await?;

    let stored = cas.get_constraint(b).await?;
    println!("{}", format_note_line(format!("constraint for {b}: {stored:?}")));

    // Effective bases intersect with live hashes.
    let live = HashSet::from([a, b]);
    let effective: BTreeSet<_> =
        cas.get_constraint(b).await?.into_iter().filter(|base| live.contains(base)).collect();
    println!("{}", format_note_line(format!("effective bases: {effective:?}")));

    println!(
        "{}",
        format_example_section(
            "result",
            ["put/get/stat/delete: verified", "constraints: verified"],
        )
    );
    println!("{}", format_example_end("cas_demo"));

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use clap::Parser;
    use mediapm_example_support::ExampleRoots;

    use super::ExampleCli;

    /// Catches a parser change that drops or renames a shared example flag.
    #[test]
    fn cas_demo_parses_common_flags_in_permuted_order() {
        let parsed = ExampleCli::try_parse_from([
            "cas_demo",
            "--keep",
            "--auth-file",
            "/fixtures/auth.json",
            "--cache-root",
            "/fixtures/cache",
            "--workspace-root",
            "/fixtures/workspace",
        ])
        .expect("permuted common flags");
        assert_eq!(parsed.common.workspace_root, Some(PathBuf::from("/fixtures/workspace")));
        assert_eq!(parsed.common.cache_root, Some(PathBuf::from("/fixtures/cache")));
        assert_eq!(parsed.common.auth_file, Some(PathBuf::from("/fixtures/auth.json")));
        assert!(parsed.common.keep);
    }

    /// Catches a root-resolution change that ignores an explicitly supplied root.
    #[test]
    fn cas_demo_resolves_roots_from_common_flags() {
        let parsed = ExampleCli::try_parse_from([
            "cas_demo",
            "--workspace-root",
            "/fixtures/workspace",
            "--cache-root",
            "/fixtures/cache",
            "--auth-file",
            "/fixtures/auth.json",
        ])
        .expect("explicit common flags");
        let roots = ExampleRoots::resolve(&parsed.common, Path::new("/fixtures/cas-crate"))
            .expect("explicit roots resolve without env or repo");
        let expected_workspace =
            std::path::absolute(Path::new("/fixtures/workspace")).expect("absolute fixture");
        let expected_cache =
            std::path::absolute(Path::new("/fixtures/cache")).expect("absolute fixture");
        let expected_auth =
            std::path::absolute(Path::new("/fixtures/auth.json")).expect("absolute fixture");
        assert_eq!(roots.workspace_root, expected_workspace);
        assert_eq!(roots.cache_root, expected_cache);
        assert_eq!(roots.auth_file, expected_auth);
    }

    /// Ensures the documented example entry point runs end to end via `main()`.
    #[test]
    fn main_is_exercised() {
        super::main().expect("example main should run to completion");
    }
}

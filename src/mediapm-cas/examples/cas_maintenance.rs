//! CAS maintenance demo — optimize, prune, GC, and repair operations.
//!
//! Run: `cargo run --example cas_maintenance -p mediapm-cas`

use std::collections::BTreeSet;
use std::path::Path;

use bytes::Bytes;
use clap::Parser;
use mediapm_cas::api::{CasApi, CasMaintenanceApi, ConstraintApi};
use mediapm_cas::storage::in_memory::new_in_memory_cas;
use mediapm_example_support::{ExampleArgs, ExampleRoots};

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
    let roots = ExampleRoots::resolve_without_auth(&args, Path::new(env!("CARGO_MANIFEST_DIR")))?;
    println!("workspace root: {}", roots.workspace_root.display());

    let cas = new_in_memory_cas();

    // --- populate with objects ---
    let data = ["foo", "bar", "baz", "qux"];
    let mut hashes = Vec::with_capacity(data.len());
    for s in &data {
        hashes.push(cas.put(Bytes::from_static(s.as_bytes())).await?);
    }
    println!("Stored {} objects.", hashes.len());

    // --- set a constraint ---
    let mut bases = BTreeSet::new();
    bases.insert(hashes[0]);
    cas.set_constraint(hashes[1], bases).await?;
    println!("Constraint: {:?} → {:?}", hashes[1], hashes[0]);

    // --- run_maintenance_cycle ---
    let opt = cas.run_maintenance_cycle().await?;
    println!(
        "Optimize: {} WAL entries consumed, maintenance: {}",
        opt.wal_entries_consumed, opt.maintenance_done
    );

    // --- prune_constraints ---
    let pruned = cas.prune_constraints().await?;
    println!(
        "Pruned {} constraint entries, {} dead bases.",
        pruned.targets_removed, pruned.bases_removed
    );

    // --- list_hashes ---
    let all = cas.list_hashes().await?;
    println!("Current objects: {}", all.len());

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
    fn cas_maintenance_parses_common_flags_in_permuted_order() {
        let parsed = ExampleCli::try_parse_from([
            "cas_maintenance",
            "--cache-root",
            "/fixtures/cache",
            "--keep",
            "--workspace-root",
            "/fixtures/workspace",
            "--auth-file",
            "/fixtures/auth.json",
        ])
        .expect("permuted common flags");
        assert_eq!(parsed.common.workspace_root, Some(PathBuf::from("/fixtures/workspace")));
        assert_eq!(parsed.common.cache_root, Some(PathBuf::from("/fixtures/cache")));
        assert_eq!(parsed.common.auth_file, Some(PathBuf::from("/fixtures/auth.json")));
        assert!(parsed.common.keep);
    }

    /// Catches a root-resolution change that ignores an explicitly supplied root.
    #[test]
    fn cas_maintenance_resolves_roots_from_common_flags() {
        let parsed = ExampleCli::try_parse_from([
            "cas_maintenance",
            "--auth-file",
            "/fixtures/auth.json",
            "--workspace-root",
            "/fixtures/workspace",
            "--cache-root",
            "/fixtures/cache",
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

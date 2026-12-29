//! This crate's environment-variable table.
//!
//! The ten clap `env = "` readers this definition declares (`Cli`'s
//! directory overrides and instance-key switches) are catalogued here with the shared
//! [`EnvVarEntry`] type, so the conductor root's composed registry can
//! render them beside `mediapm-conductor`'s own table. Four names are shared
//! with that table and carry byte-identical `default`, `doc` and `group`
//! there, which is what makes the composer's first-wins dedup render either
//! copy identically.

use mediapm_utils::env_registry::{EnvVarEntry, EnvVarGroup, EnvVarScope};

/// Environment variable names used by clap `env =` readers and registry entries.
pub mod names {
    /// `MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET`.
    pub const MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET: &str =
        "MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET";
    /// `MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET`.
    pub const MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET: &str =
        "MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET";
    /// `MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT`.
    pub const MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT: &str =
        "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT";
    /// `MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET`.
    pub const MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET: &str =
        "MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET";
    /// `MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET`.
    pub const MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET: &str =
        "MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET";
    /// `MEDIAPM_CONDUCTOR_DIR`.
    pub const MEDIAPM_CONDUCTOR_DIR: &str = "MEDIAPM_CONDUCTOR_DIR";
    /// `MEDIAPM_CAS_STORE_DIR`.
    pub const MEDIAPM_CAS_STORE_DIR: &str = "MEDIAPM_CAS_STORE_DIR";
    /// `MEDIAPM_CONDUCTOR_SCHEMAS_DIR`.
    pub const MEDIAPM_CONDUCTOR_SCHEMAS_DIR: &str = "MEDIAPM_CONDUCTOR_SCHEMAS_DIR";
    /// `MEDIAPM_CONDUCTOR_TMP_DIR`.
    pub const MEDIAPM_CONDUCTOR_TMP_DIR: &str = "MEDIAPM_CONDUCTOR_TMP_DIR";
    /// `MEDIAPM_CONDUCTOR_TOOLS_DIR`.
    pub const MEDIAPM_CONDUCTOR_TOOLS_DIR: &str = "MEDIAPM_CONDUCTOR_TOOLS_DIR";
}

/// Returns this crate's env-var table: the clap `env = "` readers declared
/// on [`Cli`](crate::Cli) and its argument structs.
#[must_use]
pub fn env_registry() -> &'static [EnvVarEntry] {
    &[
        EnvVarEntry {
            name: names::MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET,
            default: "true",
            doc: "use a conductor-owned secret for instance-key derivation.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET,
            default: "false",
            doc: "disable conductor-owned secret use for instance-key derivation.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT,
            default: "true",
            doc: "require the generated secret format and entropy sanity check.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET,
            default: "false",
            doc: "generate a secret when state says no secret was used.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET,
            default: "false",
            doc: "continue without a secret when state says one was used.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_CONDUCTOR_DIR,
            default: "",
            doc: "conductor runtime directory root; defaults to <project root>/.conductor.",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_CAS_STORE_DIR,
            default: "",
            doc: "CAS store directory root override.",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_CONDUCTOR_SCHEMAS_DIR,
            default: "",
            doc: "conductor contract-source export directory.",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_CONDUCTOR_TMP_DIR,
            default: "",
            doc: "conductor sandbox temporary directory root.",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_CONDUCTOR_TOOLS_DIR,
            default: "",
            doc: "provisioned tool payload directory.",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The instance-key switches are operator-facing policy, so the rendered
    /// `.env` template must list all five names even though none of them
    /// carries a secret value.
    #[test]
    fn instance_key_secret_env_names_are_catalogued() {
        let names: Vec<_> = env_registry().iter().map(|entry| entry.name).collect();
        for expected in [
            "MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET",
            "MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET",
            "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT",
            "MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET",
            "MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET",
        ] {
            assert!(
                names.contains(&expected),
                "conductor-cli's table is missing {expected}\ntable: {names:?}"
            );
        }
    }

    /// The clap `env = "` readers declared in this crate's command
    /// definitions must each have a table entry, so `.env.example` at the
    /// conductor root documents what this CLI actually reads.
    #[test]
    fn the_conductor_cli_table_catalogues_its_clap_env_readers() {
        let names: Vec<_> = env_registry().iter().map(|entry| entry.name).collect();
        for expected in [
            "MEDIAPM_CONDUCTOR_DIR",
            "MEDIAPM_CAS_STORE_DIR",
            "MEDIAPM_CONDUCTOR_SCHEMAS_DIR",
            "MEDIAPM_CONDUCTOR_TMP_DIR",
            "MEDIAPM_CONDUCTOR_TOOLS_DIR",
        ] {
            assert!(
                names.contains(&expected),
                "conductor-cli's table is missing {expected}\ntable: {names:?}"
            );
        }
    }

    /// Every clap `env =` reader on the `conductor` command tree must be
    /// catalogued in this registry, and every registry entry must correspond to
    /// a real clap env reader.
    #[test]
    fn clap_env_readers_and_registry_entries_match() {
        use clap::CommandFactory;
        use std::collections::BTreeSet;

        fn collect(cmd: &clap::Command, out: &mut BTreeSet<String>) {
            for arg in cmd.get_arguments() {
                if let Some(env) = arg.get_env() {
                    out.insert(env.to_string_lossy().into_owned());
                }
            }
            for sub in cmd.get_subcommands() {
                collect(sub, out);
            }
        }

        let mut clap_names = BTreeSet::new();
        collect(&crate::Cli::command(), &mut clap_names);
        let registry_names: BTreeSet<_> =
            env_registry().iter().map(|entry| entry.name.to_owned()).collect();

        let missing_from_registry: Vec<_> =
            clap_names.difference(&registry_names).cloned().collect();
        let missing_from_clap: Vec<_> = registry_names.difference(&clap_names).cloned().collect();
        assert!(
            missing_from_registry.is_empty(),
            "clap env readers missing from conductor-cli registry: {missing_from_registry:?}"
        );
        assert!(
            missing_from_clap.is_empty(),
            "conductor-cli registry entries with no clap env reader: {missing_from_clap:?}"
        );
    }

    /// The conductor CLI only reads workspace/runtime-scoped env vars.
    #[test]
    fn conductor_cli_env_registry_scopes_are_runtime() {
        let non_runtime: Vec<_> = env_registry()
            .iter()
            .filter(|entry| entry.scope != EnvVarScope::Runtime)
            .map(|entry| (entry.name, entry.scope))
            .collect();
        assert!(
            non_runtime.is_empty(),
            "conductor-cli env vars must be runtime-scoped: {non_runtime:?}"
        );
    }
}

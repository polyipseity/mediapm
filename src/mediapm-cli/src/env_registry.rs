//! This crate's environment-variable table.
//!
//! The clap `env = "` readers this definition declares are catalogued here
//! with the shared [`EnvVarEntry`] type, so the mediapm root's composed
//! registry renders them beside `mediapm-conductor`'s and `mediapm`'s tables.
//! The three `MEDIAPM_CONDUCTOR_*_CONFIG` names are shared with
//! `mediapm-conductor`'s table and carry byte-identical `default`, `doc` and
//! `group` there, which is what makes the composer's first-wins dedup render
//! either copy identically.

use mediapm_utils::env_registry::{EnvVarEntry, EnvVarGroup, EnvVarScope};

/// Environment variable names used by clap `env =` readers and registry entries.
pub mod names {
    /// `MEDIAPM_ROOT`.
    pub const MEDIAPM_ROOT: &str = "MEDIAPM_ROOT";
    /// `MEDIAPM_DIR`.
    pub const MEDIAPM_DIR: &str = "MEDIAPM_DIR";
    /// `MEDIAPM_HIERARCHY_ROOT_DIR`.
    pub const MEDIAPM_HIERARCHY_ROOT_DIR: &str = "MEDIAPM_HIERARCHY_ROOT_DIR";
    /// `MEDIAPM_CONDUCTOR_CONFIG`.
    pub const MEDIAPM_CONDUCTOR_CONFIG: &str = "MEDIAPM_CONDUCTOR_CONFIG";
    /// `MEDIAPM_CONDUCTOR_GENERATED_CONFIG`.
    pub const MEDIAPM_CONDUCTOR_GENERATED_CONFIG: &str = "MEDIAPM_CONDUCTOR_GENERATED_CONFIG";
    /// `MEDIAPM_CONDUCTOR_STATE_CONFIG`.
    pub const MEDIAPM_CONDUCTOR_STATE_CONFIG: &str = "MEDIAPM_CONDUCTOR_STATE_CONFIG";
    /// `MEDIAPM_ENV_FILE`.
    pub const MEDIAPM_ENV_FILE: &str = "MEDIAPM_ENV_FILE";
    /// `MEDIAPM_ENV_GENERATED_FILE`.
    pub const MEDIAPM_ENV_GENERATED_FILE: &str = "MEDIAPM_ENV_GENERATED_FILE";
    /// `MEDIAPM_AUTH_FILE`.
    pub const MEDIAPM_AUTH_FILE: &str = "MEDIAPM_AUTH_FILE";
    /// `MEDIAPM_MEDIAPM_SCHEMA_DIR`.
    pub const MEDIAPM_MEDIAPM_SCHEMA_DIR: &str = "MEDIAPM_MEDIAPM_SCHEMA_DIR";
    /// `MEDIAPM_MEDIA_STATE_CONFIG`.
    pub const MEDIAPM_MEDIA_STATE_CONFIG: &str = "MEDIAPM_MEDIA_STATE_CONFIG";
    /// `MEDIAPM_USER_TOOL_CACHE_DIR`.
    pub const MEDIAPM_USER_TOOL_CACHE_DIR: &str = "MEDIAPM_USER_TOOL_CACHE_DIR";
    /// `MEDIAPM_USER_CONFIG_FILE`.
    pub const MEDIAPM_USER_CONFIG_FILE: &str = "MEDIAPM_USER_CONFIG_FILE";
    /// `MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS`.
    pub const MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS: &str = "MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS";
    /// `MEDIAPM_USER_TOOL_CONTENT_CACHE_TTL_SECONDS`.
    pub const MEDIAPM_USER_TOOL_CONTENT_CACHE_TTL_SECONDS: &str =
        "MEDIAPM_USER_TOOL_CONTENT_CACHE_TTL_SECONDS";
    /// `MEDIAPM_USER_TOOL_METADATA_CACHE_TTL_SECONDS`.
    pub const MEDIAPM_USER_TOOL_METADATA_CACHE_TTL_SECONDS: &str =
        "MEDIAPM_USER_TOOL_METADATA_CACHE_TTL_SECONDS";
    /// `MEDIAPM_USER_CACHE_PRUNE_INTERVAL_SECONDS`.
    pub const MEDIAPM_USER_CACHE_PRUNE_INTERVAL_SECONDS: &str =
        "MEDIAPM_USER_CACHE_PRUNE_INTERVAL_SECONDS";
    /// `MEDIAPM_PROVISIONED_TOOL_TTL_SECONDS`.
    pub const MEDIAPM_PROVISIONED_TOOL_TTL_SECONDS: &str = "MEDIAPM_PROVISIONED_TOOL_TTL_SECONDS";
    /// `MEDIAPM_NO_PROGRESS`.
    pub const MEDIAPM_NO_PROGRESS: &str = "MEDIAPM_NO_PROGRESS";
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
}

/// Returns this crate's env-var table: the clap `env = "` readers declared
/// on [`Cli`](crate::Cli) and its argument structs.
#[expect(
    clippy::too_many_lines,
    reason = "the table is a declarative list of clap env readers; splitting it would obscure the parity contract"
)]
#[must_use]
pub fn env_registry() -> &'static [EnvVarEntry] {
    &[
        EnvVarEntry {
            name: names::MEDIAPM_ROOT,
            default: ".",
            doc: "Workspace root that contains `mediapm.ncl` and the `.mediapm/` runtime state.",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_DIR,
            default: "",
            doc: "Workspace runtime state directory (`runtime.mediapm_dir`). Default: `.mediapm/` under the workspace root.",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_HIERARCHY_ROOT_DIR,
            default: "",
            doc: "Materialized media library root (`runtime.hierarchy_root_dir`). Default: the workspace root.",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_CONDUCTOR_CONFIG,
            default: "",
            doc: "user-authored conductor document path (mediapm runtime.conductor_config).",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_CONDUCTOR_GENERATED_CONFIG,
            default: "",
            doc: "machine-managed conductor document path (mediapm runtime.conductor_generated_config).",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_CONDUCTOR_STATE_CONFIG,
            default: "",
            doc: "conductor volatile state file path (mediapm runtime.conductor_state_config).",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_ENV_FILE,
            default: "",
            doc: "User-authored dotenv file path (`runtime.env_file`). Default: `.mediapm/.env` under the workspace root.",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_ENV_GENERATED_FILE,
            default: "",
            doc: "Machine-generated dotenv file path (`runtime.env_generated_file`). Default: `.mediapm/.env.generated` under the workspace root.",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_AUTH_FILE,
            default: "",
            doc: "Workspace auth file path (`auth.file`). Default: `.mediapm/auth.json`; also exported for payload `${env.*}` resolution.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_MEDIAPM_SCHEMA_DIR,
            default: "",
            doc: "Directory where mediapm exports Nickel contract sources (`runtime.mediapm_schema_dir`). Default: `.mediapm/config/mediapm/`.",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_MEDIA_STATE_CONFIG,
            default: "",
            doc: "Mediapm state document path (`runtime.media_state_config`). Default: `.mediapm/state.json`.",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_USER_TOOL_CACHE_DIR,
            default: "",
            doc: "User-level tool download cache root. Default: the OS user cache directory (`<cache>/mediapm/cache`). Set to keep downloaded tools in an isolated directory.",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::User,
        },
        EnvVarEntry {
            name: names::MEDIAPM_USER_CONFIG_FILE,
            default: "",
            doc: "User-scope JSON config file path. Default: the platform config directory (`<config dir>/mediapm/config.json`).",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::User,
        },
        EnvVarEntry {
            name: names::MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS,
            default: "604800",
            doc: "Generic user-cache entry time-to-live, in seconds. Default: 604800 (7 days). Set to 0 to treat every entry as stale.",
            group: EnvVarGroup::Timeouts,
            scope: EnvVarScope::User,
        },
        EnvVarEntry {
            name: names::MEDIAPM_USER_TOOL_CONTENT_CACHE_TTL_SECONDS,
            default: "604800",
            doc: "User-wide tool content cache time-to-live, in seconds. Default: 604800 (7 days). Set to 0 to treat every entry as stale.",
            group: EnvVarGroup::Timeouts,
            scope: EnvVarScope::User,
        },
        EnvVarEntry {
            name: names::MEDIAPM_USER_TOOL_METADATA_CACHE_TTL_SECONDS,
            default: "86400",
            doc: "User-wide tool metadata cache time-to-live, in seconds. Default: 86400 (1 day). Set to 0 to treat every entry as stale.",
            group: EnvVarGroup::Timeouts,
            scope: EnvVarScope::User,
        },
        EnvVarEntry {
            name: names::MEDIAPM_USER_CACHE_PRUNE_INTERVAL_SECONDS,
            default: "86400",
            doc: "Background cache prune interval, in seconds. Default: 86400 (1 day). Manual `global tool-cache prune` always runs.",
            group: EnvVarGroup::Timeouts,
            scope: EnvVarScope::User,
        },
        EnvVarEntry {
            name: names::MEDIAPM_PROVISIONED_TOOL_TTL_SECONDS,
            default: "86400",
            doc: "Workspace provisioned-tool time-to-live, in seconds. Default: 86400 (1 day). Set to 0 to expire every entry at the next sweep.",
            group: EnvVarGroup::Timeouts,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: names::MEDIAPM_NO_PROGRESS,
            default: "",
            doc: "Suppress progress output when set to any value.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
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
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The clap `env = "` readers declared in this crate's command
    /// definitions must each have a table entry, so the mediapm root's
    /// `.env.example` documents what this CLI actually reads.
    #[test]
    fn the_mediapm_cli_table_catalogues_its_clap_env_readers() {
        let names: Vec<_> = env_registry().iter().map(|entry| entry.name).collect();
        for expected in [
            "MEDIAPM_ROOT",
            "MEDIAPM_DIR",
            "MEDIAPM_HIERARCHY_ROOT_DIR",
            "MEDIAPM_CONDUCTOR_CONFIG",
            "MEDIAPM_CONDUCTOR_GENERATED_CONFIG",
            "MEDIAPM_CONDUCTOR_STATE_CONFIG",
            "MEDIAPM_ENV_FILE",
            "MEDIAPM_ENV_GENERATED_FILE",
            "MEDIAPM_AUTH_FILE",
            "MEDIAPM_MEDIAPM_SCHEMA_DIR",
            "MEDIAPM_MEDIA_STATE_CONFIG",
            "MEDIAPM_USER_TOOL_CACHE_DIR",
            "MEDIAPM_USER_CONFIG_FILE",
            "MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS",
            "MEDIAPM_USER_TOOL_CONTENT_CACHE_TTL_SECONDS",
            "MEDIAPM_USER_TOOL_METADATA_CACHE_TTL_SECONDS",
            "MEDIAPM_USER_CACHE_PRUNE_INTERVAL_SECONDS",
            "MEDIAPM_PROVISIONED_TOOL_TTL_SECONDS",
            "MEDIAPM_NO_PROGRESS",
            "MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET",
            "MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET",
            "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT",
            "MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET",
            "MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET",
        ] {
            assert!(
                names.contains(&expected),
                "mediapm-cli's table is missing {expected}\ntable: {names:?}"
            );
        }
    }

    /// Every clap `env =` reader on the `mediapm` command tree must be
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
            "clap env readers missing from mediapm-cli registry: {missing_from_registry:?}"
        );
        assert!(
            missing_from_clap.is_empty(),
            "mediapm-cli registry entries with no clap env reader: {missing_from_clap:?}"
        );
    }
}

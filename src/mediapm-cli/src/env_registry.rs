//! This crate's environment-variable table.
//!
//! The clap `env = "` readers this definition declares are catalogued here
//! with the shared [`EnvVarEntry`] type, so the mediapm root's composed
//! registry renders them beside `mediapm-conductor`'s and `mediapm`'s tables.
//! The three `MEDIAPM_CONDUCTOR_*_CONFIG` names are shared with
//! `mediapm-conductor`'s table and carry byte-identical `default`, `doc` and
//! `group` there, which is what makes the composer's first-wins dedup render
//! either copy identically.

use mediapm_utils::env_registry::{EnvVarEntry, EnvVarGroup};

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
            name: "MEDIAPM_ROOT",
            default: ".",
            doc: "Workspace root hosting mediapm.ncl and .mediapm/.",
            group: EnvVarGroup::CliPaths,
        },
        EnvVarEntry {
            name: "MEDIAPM_DIR",
            default: "",
            doc: "Runtime state directory root (mediapm runtime.mediapm_dir).",
            group: EnvVarGroup::CliPaths,
        },
        EnvVarEntry {
            name: "MEDIAPM_HIERARCHY_ROOT_DIR",
            default: "",
            doc: "Materialized media library root (mediapm runtime.hierarchy_root_dir).",
            group: EnvVarGroup::CliPaths,
        },
        EnvVarEntry {
            name: "MEDIAPM_CONDUCTOR_CONFIG",
            default: "",
            doc: "User-authored conductor document path (mediapm runtime.conductor_config).",
            group: EnvVarGroup::CliPaths,
        },
        EnvVarEntry {
            name: "MEDIAPM_CONDUCTOR_GENERATED_CONFIG",
            default: "",
            doc: "Machine-managed conductor document path (mediapm runtime.conductor_generated_config).",
            group: EnvVarGroup::CliPaths,
        },
        EnvVarEntry {
            name: "MEDIAPM_CONDUCTOR_STATE_CONFIG",
            default: "",
            doc: "Conductor volatile state file path (mediapm runtime.conductor_state_config).",
            group: EnvVarGroup::CliPaths,
        },
        EnvVarEntry {
            name: "MEDIAPM_ENV_FILE",
            default: "",
            doc: "User-authored dotenv path (mediapm runtime.env_file).",
            group: EnvVarGroup::CliPaths,
        },
        EnvVarEntry {
            name: "MEDIAPM_ENV_GENERATED_FILE",
            default: "",
            doc: "Generated dotenv path (mediapm runtime.env_generated_file).",
            group: EnvVarGroup::CliPaths,
        },
        EnvVarEntry {
            name: "MEDIAPM_AUTH_FILE",
            default: "",
            doc: "Auth file path override (mediapm auth.file).",
            group: EnvVarGroup::CliPaths,
        },
        EnvVarEntry {
            name: "MEDIAPM_MEDIAPM_SCHEMA_DIR",
            default: "",
            doc: "MediaPM contract-source export directory (mediapm runtime.mediapm_schema_dir).",
            group: EnvVarGroup::CliPaths,
        },
        EnvVarEntry {
            name: "MEDIAPM_MEDIA_STATE_CONFIG",
            default: "",
            doc: "MediaPM state document path (mediapm runtime.media_state_config).",
            group: EnvVarGroup::CliPaths,
        },
        EnvVarEntry {
            name: "MEDIAPM_TOOL_CACHE_DIR",
            default: "",
            doc: "User-level tool download cache root override (`<...>/mediapm/cache`).",
            group: EnvVarGroup::CliPaths,
        },
        EnvVarEntry {
            name: "MEDIAPM_USER_CACHE_ENTRY_TTL_SECONDS",
            default: "604800",
            doc: "Generic user cache entry TTL in seconds; 7 days when unset, 0 makes every entry stale.",
            group: EnvVarGroup::Timeouts,
        },
        EnvVarEntry {
            name: "MEDIAPM_USER_TOOL_CONTENT_CACHE_TTL_SECONDS",
            default: "604800",
            doc: "User-wide tool content cache TTL in seconds; 7 days when unset, 0 makes every entry stale.",
            group: EnvVarGroup::Timeouts,
        },
        EnvVarEntry {
            name: "MEDIAPM_USER_TOOL_METADATA_CACHE_TTL_SECONDS",
            default: "86400",
            doc: "User-wide tool metadata cache TTL in seconds; 1 day when unset, 0 makes every entry stale.",
            group: EnvVarGroup::Timeouts,
        },
        EnvVarEntry {
            name: "MEDIAPM_USER_CACHE_PRUNE_INTERVAL_SECONDS",
            default: "86400",
            doc: "Background cache prune interval in seconds; 1 day when unset. A manual prune always runs.",
            group: EnvVarGroup::Timeouts,
        },
        EnvVarEntry {
            name: "MEDIAPM_PROVISIONED_TOOL_TTL_SECONDS",
            default: "86400",
            doc: "Workspace provisioned-tool TTL in seconds; 1 day when unset, 0 expires every entry at the next sweep.",
            group: EnvVarGroup::Timeouts,
        },
        EnvVarEntry {
            name: "MEDIAPM_NO_PROGRESS",
            default: "",
            doc: "Suppresses progress output when set.",
            group: EnvVarGroup::Core,
        },
        EnvVarEntry {
            name: "MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET",
            default: "true",
            doc: "Use a conductor-owned secret for instance-key derivation.",
            group: EnvVarGroup::Core,
        },
        EnvVarEntry {
            name: "MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET",
            default: "false",
            doc: "Disable conductor-owned secret use for instance-key derivation.",
            group: EnvVarGroup::Core,
        },
        EnvVarEntry {
            name: "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT",
            default: "true",
            doc: "Require the generated secret format and entropy sanity check.",
            group: EnvVarGroup::Core,
        },
        EnvVarEntry {
            name: "MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET",
            default: "false",
            doc: "Generate a secret when state says no secret was used.",
            group: EnvVarGroup::Core,
        },
        EnvVarEntry {
            name: "MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET",
            default: "false",
            doc: "Continue without a secret when state says one was used.",
            group: EnvVarGroup::Core,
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
            "MEDIAPM_TOOL_CACHE_DIR",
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
}

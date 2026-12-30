//! The conductor's own environment-variable table and the registry re-exports.
//!
//! [`EnvVarEntry`], [`EnvVarGroup`] and [`compose_env_registry`] are defined
//! in `mediapm_utils::env_registry` and re-exported here, so every consumer
//! reaches the registry through `mediapm_conductor::env_registry` while the
//! type sits in the one crate all five table-owning crates may depend on
//! (the CLI definition crates and `mediapm-test-support` must not depend back
//! on this crate). The table below is this crate's own slice of that
//! registry.

pub use mediapm_utils::env_registry::{
    EnvVarEntry, EnvVarGroup, EnvVarScope, compose_env_registry,
};

/// Returns the conductor crate's own env-var table.
///
/// This is the slice every root renders: it covers the timeouts, RPC and
/// pool knobs this crate reads (`orchestration/config.rs`,
/// `orchestration/step_worker/mod.rs`, `http/client.rs`), the conductor path
/// overrides clap reads on either side of the crate boundary, the four
/// debug-build upstream seams, the upstream-tool variables the old `.env`
/// template documented, the test-only probes, and one pointer entry naming
/// the `.env.generated` surface. A name another crate's table also
/// catalogues carries byte-identical `default`, `doc` and `group` here, so
/// the composer's first-wins dedup renders whichever copy it keeps.
#[must_use]
pub fn env_registry() -> &'static [EnvVarEntry] {
    CONDUCTOR_ENV_ENTRIES
}

/// Environment variable names catalogued by this crate's registry.
pub mod names {
    /// `MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS`.
    pub const MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS: &str =
        "MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS";
    /// `MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS`.
    pub const MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS: &str = "MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS";
    /// `MEDIAPM_HTTP_TIMEOUT_SECONDS`.
    pub const MEDIAPM_HTTP_TIMEOUT_SECONDS: &str = "MEDIAPM_HTTP_TIMEOUT_SECONDS";
    /// `MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST`.
    pub const MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST: &str = "MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST";
    /// `MEDIAPM_CONDUCTOR_WORKER_POOL_SIZE`.
    pub const MEDIAPM_CONDUCTOR_WORKER_POOL_SIZE: &str = "MEDIAPM_CONDUCTOR_WORKER_POOL_SIZE";
    /// `MEDIAPM_SOURCE_FETCH_CONCURRENCY`.
    pub const MEDIAPM_SOURCE_FETCH_CONCURRENCY: &str = "MEDIAPM_SOURCE_FETCH_CONCURRENCY";
    /// `MEDIAPM_TOOL_PROVISION_CONCURRENCY`.
    pub const MEDIAPM_TOOL_PROVISION_CONCURRENCY: &str = "MEDIAPM_TOOL_PROVISION_CONCURRENCY";
    /// `MEDIAPM_CONDUCTOR_DIR`.
    pub const MEDIAPM_CONDUCTOR_DIR: &str = "MEDIAPM_CONDUCTOR_DIR";
    /// `MEDIAPM_CONDUCTOR_TMP_DIR`.
    pub const MEDIAPM_CONDUCTOR_TMP_DIR: &str = "MEDIAPM_CONDUCTOR_TMP_DIR";
    /// `MEDIAPM_CONDUCTOR_TOOLS_DIR`.
    pub const MEDIAPM_CONDUCTOR_TOOLS_DIR: &str = "MEDIAPM_CONDUCTOR_TOOLS_DIR";
    /// `MEDIAPM_CONDUCTOR_SCHEMAS_DIR`.
    pub const MEDIAPM_CONDUCTOR_SCHEMAS_DIR: &str = "MEDIAPM_CONDUCTOR_SCHEMAS_DIR";
    /// `MEDIAPM_CONDUCTOR_CONFIG`.
    pub const MEDIAPM_CONDUCTOR_CONFIG: &str = "MEDIAPM_CONDUCTOR_CONFIG";
    /// `MEDIAPM_CONDUCTOR_GENERATED_CONFIG`.
    pub const MEDIAPM_CONDUCTOR_GENERATED_CONFIG: &str = "MEDIAPM_CONDUCTOR_GENERATED_CONFIG";
    /// `MEDIAPM_CONDUCTOR_STATE_CONFIG`.
    pub const MEDIAPM_CONDUCTOR_STATE_CONFIG: &str = "MEDIAPM_CONDUCTOR_STATE_CONFIG";
    /// `MEDIAPM_GITHUB_API_BASE`.
    pub const MEDIAPM_GITHUB_API_BASE: &str = "MEDIAPM_GITHUB_API_BASE";
    /// `MEDIAPM_GITHUB_DOWNLOAD_BASE`.
    pub const MEDIAPM_GITHUB_DOWNLOAD_BASE: &str = "MEDIAPM_GITHUB_DOWNLOAD_BASE";
    /// `MEDIAPM_MARTIN_RIEDL_BASE`.
    pub const MEDIAPM_MARTIN_RIEDL_BASE: &str = "MEDIAPM_MARTIN_RIEDL_BASE";
    /// `MEDIAPM_JELLYFIN_BASE`.
    pub const MEDIAPM_JELLYFIN_BASE: &str = "MEDIAPM_JELLYFIN_BASE";
    /// `MEDIAPM_YT_DLP_FFMPEG_LOCATION`.
    pub const MEDIAPM_YT_DLP_FFMPEG_LOCATION: &str = "MEDIAPM_YT_DLP_FFMPEG_LOCATION";
    /// `MEDIAPM_YT_DLP_JS_RUNTIMES`.
    pub const MEDIAPM_YT_DLP_JS_RUNTIMES: &str = "MEDIAPM_YT_DLP_JS_RUNTIMES";
    /// `HTTP_PROXY`.
    pub const HTTP_PROXY: &str = "HTTP_PROXY";
    /// `HTTPS_PROXY`.
    pub const HTTPS_PROXY: &str = "HTTPS_PROXY";
    /// `NO_PROXY`.
    pub const NO_PROXY: &str = "NO_PROXY";
    /// `MEDIAPM_CONDUCTOR_SCHEDULER_EWMA_ALPHA`.
    pub const MEDIAPM_CONDUCTOR_SCHEDULER_EWMA_ALPHA: &str =
        "MEDIAPM_CONDUCTOR_SCHEDULER_EWMA_ALPHA";
    /// `MEDIAPM_CONDUCTOR_TEST_ENV_VARS_HOST_VALUE`.
    pub const MEDIAPM_CONDUCTOR_TEST_ENV_VARS_HOST_VALUE: &str =
        "MEDIAPM_CONDUCTOR_TEST_ENV_VARS_HOST_VALUE";
    /// `MEDIAPM_CONDUCTOR_TEST_ENV_VARS_UNSET_HOST_VALUE`.
    pub const MEDIAPM_CONDUCTOR_TEST_ENV_VARS_UNSET_HOST_VALUE: &str =
        "MEDIAPM_CONDUCTOR_TEST_ENV_VARS_UNSET_HOST_VALUE";
    /// `MEDIAPM_CONDUCTOR_TEST_UNSET_VAR`.
    pub const MEDIAPM_CONDUCTOR_TEST_UNSET_VAR: &str = "MEDIAPM_CONDUCTOR_TEST_UNSET_VAR";
    /// `MEDIAPM_T2_BOOT_PROBE`.
    pub const MEDIAPM_T2_BOOT_PROBE: &str = "MEDIAPM_T2_BOOT_PROBE";
    /// `MEDIAPM_TEST_TOOL_CONFIG_LITERAL`.
    pub const MEDIAPM_TEST_TOOL_CONFIG_LITERAL: &str = "MEDIAPM_TEST_TOOL_CONFIG_LITERAL";
    /// `MEDIAPM_TEST_TOOL_CONFIG_ONLY`.
    pub const MEDIAPM_TEST_TOOL_CONFIG_ONLY: &str = "MEDIAPM_TEST_TOOL_CONFIG_ONLY";
    /// `MEDIAPM_TEST_INHERITED`.
    pub const MEDIAPM_TEST_INHERITED: &str = "MEDIAPM_TEST_INHERITED";
    /// `MEDIAPM_<TOOL>_<OS>` (pattern).
    pub const MEDIAPM_TOOL_OS_PATTERN: &str = "MEDIAPM_<TOOL>_<OS>";
}

/// The flat catalogue [`env_registry`] returns: one entry per variable, in
/// `EnvVarGroup` declaration order.
const CONDUCTOR_ENV_ENTRIES: &[EnvVarEntry] = &[
    EnvVarEntry {
        name: names::MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS,
        default: "900",
        doc: "step executable timeout in seconds; 900 (15 minutes) when unset or not a positive number.",
        group: EnvVarGroup::Timeouts,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS,
        default: "300",
        doc: "conductor RPC timeout in seconds; 300 when unset, zero or unparseable.",
        group: EnvVarGroup::Timeouts,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_HTTP_TIMEOUT_SECONDS,
        default: "1800",
        doc: "shared HTTP request timeout in seconds; 1800 (30 minutes) when unset, values below 30 ignored.",
        group: EnvVarGroup::Timeouts,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST,
        default: "4",
        doc: "concurrent HTTP requests per host:port across every client; 4 when unset, zero or unparseable.",
        group: EnvVarGroup::Concurrency,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_CONDUCTOR_WORKER_POOL_SIZE,
        default: "",
        doc: "step-worker pool size; the host's available parallelism (minimum 1) when unset or zero.",
        group: EnvVarGroup::Concurrency,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_SOURCE_FETCH_CONCURRENCY,
        default: "",
        doc: "concurrent downloads inside one tool's fetch phase; every source starts when unset or zero.",
        group: EnvVarGroup::Concurrency,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_TOOL_PROVISION_CONCURRENCY,
        default: "",
        doc: "concurrent provisioning entries; every entry starts when unset or zero.",
        group: EnvVarGroup::Concurrency,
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
    EnvVarEntry {
        name: names::MEDIAPM_CONDUCTOR_SCHEMAS_DIR,
        default: "",
        doc: "conductor contract-source export directory.",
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
        name: names::MEDIAPM_GITHUB_API_BASE,
        default: "",
        doc: "debug builds only: GitHub REST API base URL override.",
        group: EnvVarGroup::DebugSeams,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_GITHUB_DOWNLOAD_BASE,
        default: "",
        doc: "debug builds only: GitHub release download base URL override.",
        group: EnvVarGroup::DebugSeams,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_MARTIN_RIEDL_BASE,
        default: "",
        doc: "debug builds only: martin-riedl ffmpeg mirror base URL override.",
        group: EnvVarGroup::DebugSeams,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_JELLYFIN_BASE,
        default: "",
        doc: "debug builds only: jellyfin repository base URL override.",
        group: EnvVarGroup::DebugSeams,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_YT_DLP_FFMPEG_LOCATION,
        default: "",
        doc: "consumed by yt-dlp: directory holding the ffmpeg binary yt-dlp should use; mediapm reads it nowhere.",
        group: EnvVarGroup::Upstream,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_YT_DLP_JS_RUNTIMES,
        default: "",
        doc: "consumed by yt-dlp: JavaScript runtime selection; mediapm reads it nowhere.",
        group: EnvVarGroup::Upstream,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::HTTP_PROXY,
        default: "",
        doc: "consumed by upstream tools; mediapm reads it nowhere.",
        group: EnvVarGroup::Upstream,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::HTTPS_PROXY,
        default: "",
        doc: "consumed by upstream tools; mediapm reads it nowhere.",
        group: EnvVarGroup::Upstream,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::NO_PROXY,
        default: "",
        doc: "consumed by upstream tools: comma-separated host exclusions; mediapm reads it nowhere.",
        group: EnvVarGroup::Upstream,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_CONDUCTOR_SCHEDULER_EWMA_ALPHA,
        default: "0.35",
        doc: "test-only: scheduler EWMA alpha; 0.35 when unset or out of range; no production reader.",
        group: EnvVarGroup::TestOnly,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_CONDUCTOR_TEST_ENV_VARS_HOST_VALUE,
        default: "",
        doc: "test-only: host-value probe for document env_vars precedence tests.",
        group: EnvVarGroup::TestOnly,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_CONDUCTOR_TEST_ENV_VARS_UNSET_HOST_VALUE,
        default: "",
        doc: "test-only: unset-host probe for document env_vars precedence tests.",
        group: EnvVarGroup::TestOnly,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_CONDUCTOR_TEST_UNSET_VAR,
        default: "",
        doc: "test-only: unset-variable probe for the env parse helper's unit test.",
        group: EnvVarGroup::TestOnly,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_T2_BOOT_PROBE,
        default: "",
        doc: "test-only: CLI boot probe; the seeded .env value must be visible in-process after ensure_conductor.",
        group: EnvVarGroup::TestOnly,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_TEST_TOOL_CONFIG_LITERAL,
        default: "",
        doc: "test-only: fixture name inside a tool-config test document.",
        group: EnvVarGroup::TestOnly,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_TEST_TOOL_CONFIG_ONLY,
        default: "",
        doc: "test-only: fixture name inside a tool-config test document.",
        group: EnvVarGroup::TestOnly,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_TEST_INHERITED,
        default: "",
        doc: "test-only: fixture name inside a platform inherited-env test document.",
        group: EnvVarGroup::TestOnly,
        scope: EnvVarScope::Runtime,
    },
    EnvVarEntry {
        name: names::MEDIAPM_TOOL_OS_PATTERN,
        default: "",
        doc: "pattern written into .env.generated at tool sync: absolute paths of each provisioned tool payload directory and binary.",
        group: EnvVarGroup::ToolGenerated,
        scope: EnvVarScope::Runtime,
    },
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_composer_orders_within_groups_deterministically() {
        const MEDIAPM_B: &str = "MEDIAPM_B";
        const MEDIAPM_A: &str = "MEDIAPM_A";
        let a = EnvVarEntry {
            name: MEDIAPM_B,
            default: "1",
            doc: "b",
            group: EnvVarGroup::Timeouts,
            scope: EnvVarScope::Runtime,
        };
        let z = EnvVarEntry {
            name: MEDIAPM_A,
            default: "2",
            doc: "a",
            group: EnvVarGroup::Timeouts,
            scope: EnvVarScope::Runtime,
        };
        let merged = compose_env_registry(&[std::slice::from_ref(&a), std::slice::from_ref(&z)]);
        let names: Vec<_> = merged.iter().map(|e| e.name).collect();
        assert_eq!(names, ["MEDIAPM_A", "MEDIAPM_B"]);
    }

    /// The conductor's own table must catalogue every variable its crate (or
    /// the brief's minimum list) reads, so a new reader without a registry
    /// entry fails here instead of silently missing from `.env.example`.
    #[test]
    fn the_conductor_table_catalogues_the_conductor_surface() {
        let table = env_registry();
        let names: Vec<_> = table.iter().map(|entry| entry.name).collect();
        for expected in [
            "MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS",
            "MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS",
            "MEDIAPM_CONDUCTOR_WORKER_POOL_SIZE",
            "MEDIAPM_CONDUCTOR_SCHEDULER_EWMA_ALPHA",
            "MEDIAPM_CONDUCTOR_DIR",
            "MEDIAPM_CONDUCTOR_TMP_DIR",
            "MEDIAPM_CONDUCTOR_TOOLS_DIR",
            "MEDIAPM_CONDUCTOR_SCHEMAS_DIR",
            "MEDIAPM_CONDUCTOR_CONFIG",
            "MEDIAPM_CONDUCTOR_GENERATED_CONFIG",
            "MEDIAPM_CONDUCTOR_STATE_CONFIG",
            "MEDIAPM_CONDUCTOR_TEST_ENV_VARS_HOST_VALUE",
            "MEDIAPM_CONDUCTOR_TEST_ENV_VARS_UNSET_HOST_VALUE",
            "MEDIAPM_CONDUCTOR_TEST_UNSET_VAR",
            "MEDIAPM_T2_BOOT_PROBE",
            "MEDIAPM_TEST_TOOL_CONFIG_LITERAL",
            "MEDIAPM_TEST_TOOL_CONFIG_ONLY",
            "MEDIAPM_TEST_INHERITED",
            "MEDIAPM_HTTP_TIMEOUT_SECONDS",
            "MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST",
            "MEDIAPM_SOURCE_FETCH_CONCURRENCY",
            "MEDIAPM_TOOL_PROVISION_CONCURRENCY",
            "MEDIAPM_GITHUB_API_BASE",
            "MEDIAPM_GITHUB_DOWNLOAD_BASE",
            "MEDIAPM_MARTIN_RIEDL_BASE",
            "MEDIAPM_JELLYFIN_BASE",
            "MEDIAPM_YT_DLP_FFMPEG_LOCATION",
            "MEDIAPM_YT_DLP_JS_RUNTIMES",
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "NO_PROXY",
        ] {
            assert!(
                names.contains(&expected),
                "conductor's table is missing {expected}\ntable: {names:?}"
            );
        }
    }

    /// The four upstream seams are debug-build-only redirects; their doc line
    /// must say so, because a release build ignores them entirely.
    #[test]
    fn the_conductor_seam_entries_declare_debug_builds_only() {
        for seam in [
            "MEDIAPM_GITHUB_API_BASE",
            "MEDIAPM_GITHUB_DOWNLOAD_BASE",
            "MEDIAPM_MARTIN_RIEDL_BASE",
            "MEDIAPM_JELLYFIN_BASE",
        ] {
            let entry = env_registry()
                .iter()
                .find(|entry| entry.name == seam)
                .unwrap_or_else(|| panic!("conductor's table has no entry for {seam}"));
            assert!(
                entry.doc.starts_with("debug builds only"),
                "{seam} must lead with 'debug builds only', got: {}",
                entry.doc
            );
        }
    }

    /// The conductor registry models runtime/process-scoped variables.
    #[test]
    fn the_conductor_env_registry_scopes_are_runtime() {
        let non_runtime: Vec<_> = env_registry()
            .iter()
            .filter(|entry| entry.scope != EnvVarScope::Runtime)
            .map(|entry| (entry.name, entry.scope))
            .collect();
        assert!(
            non_runtime.is_empty(),
            "conductor env vars must be runtime-scoped: {non_runtime:?}"
        );
    }

    /// Every name constant catalogued by this module is present in the table,
    /// and the table has no entry without a matching `names` constant.
    #[test]
    fn env_registry_names_module_matches_entries() {
        let table = env_registry();
        let table_names: Vec<_> = table.iter().map(|entry| entry.name).collect();
        let named = [
            names::MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS,
            names::MEDIAPM_CONDUCTOR_RPC_TIMEOUT_SECONDS,
            names::MEDIAPM_HTTP_TIMEOUT_SECONDS,
            names::MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST,
            names::MEDIAPM_CONDUCTOR_WORKER_POOL_SIZE,
            names::MEDIAPM_SOURCE_FETCH_CONCURRENCY,
            names::MEDIAPM_TOOL_PROVISION_CONCURRENCY,
            names::MEDIAPM_CONDUCTOR_DIR,
            names::MEDIAPM_CONDUCTOR_TMP_DIR,
            names::MEDIAPM_CONDUCTOR_TOOLS_DIR,
            names::MEDIAPM_CONDUCTOR_SCHEMAS_DIR,
            names::MEDIAPM_CONDUCTOR_CONFIG,
            names::MEDIAPM_CONDUCTOR_GENERATED_CONFIG,
            names::MEDIAPM_CONDUCTOR_STATE_CONFIG,
            names::MEDIAPM_GITHUB_API_BASE,
            names::MEDIAPM_GITHUB_DOWNLOAD_BASE,
            names::MEDIAPM_MARTIN_RIEDL_BASE,
            names::MEDIAPM_JELLYFIN_BASE,
            names::MEDIAPM_YT_DLP_FFMPEG_LOCATION,
            names::MEDIAPM_YT_DLP_JS_RUNTIMES,
            names::HTTP_PROXY,
            names::HTTPS_PROXY,
            names::NO_PROXY,
            names::MEDIAPM_CONDUCTOR_SCHEDULER_EWMA_ALPHA,
            names::MEDIAPM_CONDUCTOR_TEST_ENV_VARS_HOST_VALUE,
            names::MEDIAPM_CONDUCTOR_TEST_ENV_VARS_UNSET_HOST_VALUE,
            names::MEDIAPM_CONDUCTOR_TEST_UNSET_VAR,
            names::MEDIAPM_T2_BOOT_PROBE,
            names::MEDIAPM_TEST_TOOL_CONFIG_LITERAL,
            names::MEDIAPM_TEST_TOOL_CONFIG_ONLY,
            names::MEDIAPM_TEST_INHERITED,
            names::MEDIAPM_TOOL_OS_PATTERN,
        ];
        for expected in named {
            assert!(
                table_names.contains(&expected),
                "conductor env registry missing names constant {expected}"
            );
        }
        assert_eq!(
            named.len(),
            table_names.len(),
            "names module and registry table must stay in 1:1 parity; \
             add a names constant for every table entry and a table entry for every names constant"
        );
        assert!(
            table_names.contains(&names::MEDIAPM_TOOL_OS_PATTERN),
            "the tool-os pattern entry must be catalogued via names::MEDIAPM_TOOL_OS_PATTERN"
        );
    }
}

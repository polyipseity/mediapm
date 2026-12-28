//! mediapm's env-var table and the root registry composition.
//!
//! [`env_registry`] is this crate's own slice: the provider seams, the
//! provisioning and fetch concurrency knobs, the shared HTTP timeout and
//! per-host concurrency limit, media-tagger's binary override, the user-config
//! path seam, the progress debug sink and the test/example-only isolation
//! roots and self-binary fixture hook, and the example preflight opt-out. [`composed_env_registry`]
//! is what the runtime root renders:
//! conductor's table first (design B1 ordering), this crate's beside it,
//! and the `mediapm-cli` clap readers when the `cli` feature is on, all
//! through [`compose_env_registry`]'s first-wins dedup, so a name two
//! tables catalogue renders once with byte-identical content.
//!
//! `mediapm-test-support`'s table is composed from test code only: the crate
//! is a dev-dependency, so production builds of this crate cannot reach it.

use mediapm_utils::env_registry::{EnvVarEntry, EnvVarGroup, EnvVarScope, compose_env_registry};

/// Returns mediapm's own env-var table.
///
/// Every entry corresponds to a `*_ENV` const or a documented literal read:
/// the four provider seams (`tools/provider/{mod.rs,ffmpeg.rs}`),
/// `MEDIAPM_HTTP_TIMEOUT_SECONDS` (`builtins/media_tagger/musicbrainz.rs`),
/// `MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST` (`mediapm-utils/src/http_gate.rs`),
/// `MEDIAPM_MEDIA_TAGGER_FFMPEG_BIN` (`builtins/media_tagger/mod.rs`),
/// `MEDIAPM_UPDATE_FIXTURES`
/// (`materializer/resolve.rs`, cfg(test)) and the example-isolation roots
/// (`example_isolation.rs`), the self-binary fixture hook
/// (`conductor_bridge/sync/mod.rs`, read by integration tests) and the five
/// conductor-owned instance-key switches are read under `src/mediapm/src`,
/// while `MEDIAPM_TOOL_PROVISION_CONCURRENCY` and
/// `MEDIAPM_SOURCE_FETCH_CONCURRENCY` are read only by `mediapm-conductor`'s
/// task pool (`task_pool.rs`) and `MEDIAPM_PROGRESS_DEBUG` only by
/// `mediapm-utils` (`progress/inner/debug.rs`). Names shared with
/// other tables carry byte-identical `default`, `doc` and `group`, which is
/// what makes the composer's first-wins dedup render either copy
/// identically.
#[must_use]
#[expect(
    clippy::too_many_lines,
    reason = "the table is a declarative list of clap env readers; splitting it would obscure the parity contract"
)]
pub fn env_registry() -> &'static [EnvVarEntry] {
    &[
        EnvVarEntry {
            name: "MEDIAPM_HTTP_TIMEOUT_SECONDS",
            default: "1800",
            doc: "shared HTTP request timeout in seconds; 1800 (30 minutes) when unset, values below 30 ignored.",
            group: EnvVarGroup::Timeouts,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST",
            default: "4",
            doc: "concurrent HTTP requests per host:port across every client; 4 when unset, zero or unparseable.",
            group: EnvVarGroup::Concurrency,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_SOURCE_FETCH_CONCURRENCY",
            default: "",
            doc: "concurrent downloads inside one tool's fetch phase; every source starts when unset or zero.",
            group: EnvVarGroup::Concurrency,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_TOOL_PROVISION_CONCURRENCY",
            default: "",
            doc: "concurrent provisioning entries; every entry starts when unset or zero.",
            group: EnvVarGroup::Concurrency,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_GITHUB_API_BASE",
            default: "",
            doc: "debug builds only: GitHub REST API base URL override.",
            group: EnvVarGroup::DebugSeams,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_GITHUB_DOWNLOAD_BASE",
            default: "",
            doc: "debug builds only: GitHub release download base URL override.",
            group: EnvVarGroup::DebugSeams,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_MARTIN_RIEDL_BASE",
            default: "",
            doc: "debug builds only: martin-riedl ffmpeg mirror base URL override.",
            group: EnvVarGroup::DebugSeams,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_JELLYFIN_BASE",
            default: "",
            doc: "debug builds only: jellyfin repository base URL override.",
            group: EnvVarGroup::DebugSeams,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_ACOUSTID_BASE",
            default: "",
            doc: "Debug-build only: AcoustID API base URL override. Ignored in release builds.",
            group: EnvVarGroup::DebugSeams,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_PROGRESS_DEBUG",
            default: "",
            doc: "progress debug JSONL sink: 'auto' or a file path; unset disables it.",
            group: EnvVarGroup::DebugSeams,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_USER_CACHE_DIR",
            default: "",
            doc: "User-scope cache root directory. Default: the platform cache directory (`<cache dir>/mediapm`).",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::User,
        },
        EnvVarEntry {
            name: "MEDIAPM_USER_CONFIG_DIR",
            default: "",
            doc: "User-scope config root directory. Default: the platform config directory (`<config dir>/mediapm`).",
            group: EnvVarGroup::CliPaths,
            scope: EnvVarScope::User,
        },
        EnvVarEntry {
            name: "MEDIAPM_MEDIA_TAGGER_FFMPEG_BIN",
            default: "",
            doc: "manual override for media-tagger's ffmpeg binary (normally generated into .env.generated).",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_OAUTH_CALLBACK_PORT",
            default: "0",
            doc: "loopback port for OAuth browser login; 0 picks an ephemeral port, and the bound port is used in the redirect.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_UPDATE_FIXTURES",
            default: "",
            doc: "test-only: enabled token rewrites materialization golden fixtures.",
            group: EnvVarGroup::TestOnly,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_EXAMPLE_OUTPUT_ROOT",
            default: "",
            doc: "test-only: isolated output root for examples-as-tests.",
            group: EnvVarGroup::TestOnly,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_EXAMPLE_CACHE_ROOT",
            default: "",
            doc: "test-only: isolated download cache root for examples-as-tests.",
            group: EnvVarGroup::TestOnly,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_SELF_BINARY_DIR",
            default: "",
            doc: "test-only: directory standing in for the running executable; its libexec/mediapm/ holds hermetic self-binary fixtures for sync provisioning tests.",
            group: EnvVarGroup::TestOnly,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_SKIP_CROSS_BUILD",
            default: "",
            doc: "test-only: examples stage no cross-platform self-binary shims when set.",
            group: EnvVarGroup::TestOnly,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_TAGGER_CACHE_DIR",
            default: "",
            doc: "tagger cache directory exported for payload ${env.*} resolution; derived from runtime paths by mediapm.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE",
            default: "",
            doc: "tagger network cache index schema file path exported for payload ${env.*} resolution; derived/exported by mediapm.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_AUTH_FILE",
            default: "",
            doc: "Workspace auth file path (`auth.file`). Default: `.mediapm/auth.json`; also exported for payload `${env.*}` resolution.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET",
            default: "true",
            doc: "use a conductor-owned secret for instance-key derivation.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET",
            default: "false",
            doc: "disable conductor-owned secret use for instance-key derivation.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT",
            default: "true",
            doc: "require the generated secret format and entropy sanity check.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET",
            default: "false",
            doc: "generate a secret when state says no secret was used.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
        EnvVarEntry {
            name: "MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET",
            default: "false",
            doc: "continue without a secret when state says one was used.",
            group: EnvVarGroup::Core,
            scope: EnvVarScope::Runtime,
        },
    ]
}

/// Returns the registry a mediapm runtime root renders and seeds from.
///
/// Conductor's table leads, this crate's follows, and the `mediapm-cli`
/// table joins when the `cli` feature is enabled (this crate's default),
/// so a `.env.example` or `.env` seed at the mediapm root documents every
/// variable a `mediapm` run reads. Deterministic: the same tables always
/// compose to the same bytes.
#[must_use]
pub fn composed_env_registry() -> Vec<EnvVarEntry> {
    let slices: Vec<&[EnvVarEntry]> = vec![
        mediapm_conductor::env_registry::env_registry(),
        env_registry(),
        #[cfg(feature = "cli")]
        mediapm_cli::env_registry::env_registry(),
    ];
    compose_env_registry(&slices)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every runtime env var this crate reads (provider seams, provisioning
    /// and fetch concurrency, the HTTP timeout, media-tagger's binary
    /// override, the progress debug sink, the example-isolation roots
    /// and the fixture rewrite toggle) must have a table entry, so the
    /// composed root registry documents what a mediapm run actually reads.
    #[test]
    fn the_mediapm_table_catalogues_its_runtime_readers() {
        let names: Vec<_> = env_registry().iter().map(|entry| entry.name).collect();
        for expected in [
            "MEDIAPM_GITHUB_API_BASE",
            "MEDIAPM_GITHUB_DOWNLOAD_BASE",
            "MEDIAPM_MARTIN_RIEDL_BASE",
            "MEDIAPM_JELLYFIN_BASE",
            "MEDIAPM_ACOUSTID_BASE",
            "MEDIAPM_PROGRESS_DEBUG",
            "MEDIAPM_TOOL_PROVISION_CONCURRENCY",
            "MEDIAPM_SOURCE_FETCH_CONCURRENCY",
            "MEDIAPM_HTTP_TIMEOUT_SECONDS",
            "MEDIAPM_HTTP_MAX_CONCURRENT_PER_HOST",
            "MEDIAPM_MEDIA_TAGGER_FFMPEG_BIN",
            "MEDIAPM_USER_CACHE_DIR",
            "MEDIAPM_USER_CONFIG_DIR",
            "MEDIAPM_OAUTH_CALLBACK_PORT",
            "MEDIAPM_TAGGER_CACHE_DIR",
            "MEDIAPM_TAGGER_CACHE_INDEX_SCHEMA_FILE",
            "MEDIAPM_AUTH_FILE",
            "MEDIAPM_UPDATE_FIXTURES",
            "MEDIAPM_EXAMPLE_OUTPUT_ROOT",
            "MEDIAPM_EXAMPLE_CACHE_ROOT",
            "MEDIAPM_SELF_BINARY_DIR",
            "MEDIAPM_SKIP_CROSS_BUILD",
        ] {
            assert!(
                names.contains(&expected),
                "mediapm's table is missing {expected}\ntable: {names:?}"
            );
        }
    }

    /// Credentials live in the unified auth file, never in the runtime env
    /// surface: a registry entry would advertise a credential source that no
    /// production reader accepts.
    #[test]
    fn credential_env_names_are_absent_from_the_runtime_registry() {
        let names: Vec<_> = env_registry().iter().map(|entry| entry.name).collect();
        for removed in
            ["ACOUSTID_API_KEY", "MUSICBRAINZ_OAUTH_CLIENT_ID", "MUSICBRAINZ_OAUTH_CLIENT_SECRET"]
        {
            assert!(!names.contains(&removed), "{removed} must be absent: {names:?}");
        }
    }

    /// The composed registry must carry each slice's surface exactly once:
    /// conductor's timeout knob and mediapm's binary override prove the
    /// slices joined, and each seam proves the mandated overlap deduplicated
    /// instead of rendering twice. Credential names must stay absent from
    /// every slice: `mediapm auth` now owns those secrets.
    #[test]
    fn the_composed_registry_carries_every_slice() {
        let names: Vec<_> = composed_env_registry().iter().map(|entry| entry.name).collect();
        assert!(
            names.contains(&"MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS"),
            "conductor's slice is missing from the composed registry: {names:?}"
        );
        assert!(
            names.contains(&"MEDIAPM_MEDIA_TAGGER_FFMPEG_BIN"),
            "mediapm's slice is missing from the composed registry: {names:?}"
        );
        for removed in
            ["ACOUSTID_API_KEY", "MUSICBRAINZ_OAUTH_CLIENT_ID", "MUSICBRAINZ_OAUTH_CLIENT_SECRET"]
        {
            assert!(
                !names.contains(&removed),
                "{removed} must be absent from the composed registry: {names:?}"
            );
        }
        #[cfg(feature = "cli")]
        assert!(
            names.contains(&"MEDIAPM_ROOT"),
            "mediapm-cli's slice is missing from the composed registry: {names:?}"
        );
        for seam in [
            "MEDIAPM_GITHUB_API_BASE",
            "MEDIAPM_GITHUB_DOWNLOAD_BASE",
            "MEDIAPM_MARTIN_RIEDL_BASE",
            "MEDIAPM_JELLYFIN_BASE",
        ] {
            let count = names.iter().filter(|name| **name == seam).count();
            assert_eq!(count, 1, "{seam} must render once, rendered {count} times");
        }
    }

    /// Scope naming policy: `USER_` in the env name iff the entry is
    /// user-scoped. This keeps the naming convention machine-checkable.
    #[test]
    fn env_name_user_scope_policy_holds() {
        use mediapm_utils::env_registry::EnvVarScope;
        for entry in composed_env_registry() {
            let has_user = entry.name.contains("USER_");
            let is_user = entry.scope == EnvVarScope::User;
            assert_eq!(
                has_user, is_user,
                "name/scope mismatch for {}: has USER_={}, scope={:?}",
                entry.name, has_user, entry.scope
            );
        }
    }

    /// A name two tables catalogue must carry byte-identical `default`,
    /// `doc` and `group` in both, or the composer's first-wins dedup would
    /// silently render one crate's wording over another's. This guard pairs
    /// every table the workspace ships — conductor's, this crate's,
    /// test-support's, `mediapm-cli`'s and `mediapm-conductor-cli`'s — so
    /// that drift is a suite failure instead of a render surprise.
    /// The five instance-key switches are conductor-owned names: mediapm
    /// repeats the conductor CLI's entries verbatim, so the composed root
    /// registry cannot render a second spelling of a switch a caller already
    /// knows from `conductor`.
    #[cfg(feature = "cli")]
    #[test]
    fn mediapm_secret_env_names_match_the_conductor_cli_table() {
        let conductor = mediapm_conductor_cli::env_registry::env_registry();
        let mediapm_cli_table = mediapm_cli::env_registry::env_registry();
        for name in [
            "MEDIAPM_CONDUCTOR_USE_INSTANCE_KEY_SECRET",
            "MEDIAPM_CONDUCTOR_NO_USE_INSTANCE_KEY_SECRET",
            "MEDIAPM_CONDUCTOR_REQUIRE_GENERATED_INSTANCE_KEY_SECRET_FORMAT",
            "MEDIAPM_CONDUCTOR_FORCE_GENERATE_INSTANCE_KEY_SECRET",
            "MEDIAPM_CONDUCTOR_FORCE_DISABLE_INSTANCE_KEY_SECRET",
        ] {
            let expected = conductor
                .iter()
                .find(|entry| entry.name == name)
                .unwrap_or_else(|| panic!("conductor CLI does not catalogue {name}"));
            let actual = mediapm_cli_table
                .iter()
                .find(|entry| entry.name == name)
                .unwrap_or_else(|| panic!("mediapm CLI does not catalogue {name}"));
            assert_eq!(
                actual, expected,
                "{name} must be byte-identical to the conductor CLI entry"
            );
        }
    }

    #[test]
    fn shared_names_carry_identical_entries_across_tables() {
        let tables = {
            #[cfg_attr(not(feature = "cli"), allow(unused_mut))]
            let mut tables: Vec<&[EnvVarEntry]> = vec![
                mediapm_conductor::env_registry::env_registry(),
                env_registry(),
                mediapm_test_support::env_registry::env_registry(),
                mediapm_conductor_cli::env_registry::env_registry(),
            ];
            #[cfg(feature = "cli")]
            tables.push(mediapm_cli::env_registry::env_registry());
            tables
        };
        for (index, table) in tables.iter().enumerate() {
            for other in &tables[index + 1..] {
                for entry in *table {
                    if let Some(foreign) =
                        other.iter().find(|candidate| candidate.name == entry.name)
                    {
                        assert_eq!(
                            entry, foreign,
                            "shared name {} differs between tables",
                            entry.name
                        );
                    }
                }
            }
        }
    }
}

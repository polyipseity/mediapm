//! The one place an end-to-end test spawns the real `mediapm` binary.
//!
//! Both subprocess suites in this directory go through [`run_sync`] or
//! [`run_tool_sync`], so the isolation a child process needs is stated once:
//! `--user-cache-dir <cache_home>` puts the user cache inside the test's own
//! directory, `MEDIAPM_USER_CONFIG_DIR` points the user-scope config dir at it
//! so a run never reads or generates the real user document, and every ambient
//! `MEDIAPM_*` variable is removed so a `MEDIAPM_ROOT` or
//! `MEDIAPM_PROGRESS_DEBUG` in the test process cannot steer the child. `PATH`
//! and the rest of the environment are left alone so the binary resolves the
//! same tools it normally would.

use std::path::Path;
use std::process::{Command, Output};

/// Runs `mediapm --root <workspace> sync`, optionally with `--no-progress`, and
/// returns the captured process output.
pub(crate) fn run_sync(workspace: &Path, cache_home: &Path, no_progress: bool) -> Output {
    run(&["sync".to_string()], workspace, cache_home, no_progress)
}

/// Runs `mediapm --root <workspace> tool sync`, optionally with `--no-progress`,
/// and returns the captured process output.
///
/// The same isolation as [`run_sync`]; only the subcommand differs.
pub(crate) fn run_tool_sync(workspace: &Path, cache_home: &Path, no_progress: bool) -> Output {
    run(&["tool".to_string(), "sync".to_string()], workspace, cache_home, no_progress)
}

/// Runs `mediapm --root <workspace> conductor <args>` and returns the captured
/// process output.
///
/// The same isolation as [`run_sync`]; the conductor passthrough derives its
/// runtime paths from `--root`, so `cache_home` only feeds the global flag.
pub(crate) fn run_conductor(workspace: &Path, cache_home: &Path, args: &[&str]) -> Output {
    let mut subcommand = vec!["conductor".to_string()];
    subcommand.extend(args.iter().map(|arg| (*arg).to_string()));
    run(&subcommand, workspace, cache_home, false)
}

/// Spawns the binary against `workspace` with `subcommand`, under the
/// environment isolation both subprocess suites depend on.
fn run(subcommand: &[String], workspace: &Path, cache_home: &Path, no_progress: bool) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mediapm"));
    command.arg("--root").arg(workspace);
    command.arg("--user-cache-dir").arg(cache_home);
    command.args(subcommand);
    if no_progress {
        command.arg("--no-progress");
    }
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("MEDIAPM_") {
            command.env_remove(&key);
        }
    }
    // Set after the sweep: the user-scope config is a real per-user document,
    // so the child gets a throwaway config dir inside the test's cache directory.
    command.env("MEDIAPM_USER_CONFIG_DIR", cache_home);
    command.output().expect("mediapm binary should run")
}

/// Sentinel secrets stored beside real identities.
///
/// The banner names a service, never its credential, so every test that seeds
/// this file can assert none of these strings reaches a captured stream.
pub(crate) const AUTH_SENTINEL_SECRETS: [&str; 6] = [
    "sentinel-github-token",
    "sentinel-mb-secret",
    "sentinel-mb-access",
    "sentinel-acoustid-key",
    "sentinel-acoustid-user-key",
    "sentinel-mb-refresh",
];

/// Writes one auth file, holding all three services, into `workspace`.
///
/// The path is the default effective one (`<workspace>/.mediapm/auth.json`),
/// so a run started with only `--root` reads it without an `auth.file`
/// override. `GitHub` carries a login, `MusicBrainz` a session and a cached
/// identity, and `AcoustID` stored keys.
pub(crate) fn seed_auth_file(workspace: &Path) {
    use mediapm::auth::store::{
        AcoustIdCredential, AuthCache, AuthFile, AuthServices, CacheEntry, GitHubCredential,
        MusicBrainzCredential, MusicBrainzIdentity, MusicBrainzSession, MusicBrainzToken,
        save_auth_file,
    };

    let auth = AuthFile {
        services: AuthServices {
            github: Some(GitHubCredential {
                token: AUTH_SENTINEL_SECRETS[0].to_string(),
                login: "octocat".to_string(),
            }),
            musicbrainz: Some(MusicBrainzCredential {
                client_id: "sentinel-client-id".to_string(),
                client_secret: AUTH_SENTINEL_SECRETS[1].to_string(),
                session: Some(MusicBrainzSession {
                    token: MusicBrainzToken {
                        access_token: AUTH_SENTINEL_SECRETS[2].to_string(),
                        refresh_token: Some(AUTH_SENTINEL_SECRETS[5].to_string()),
                        expires_at_unix: u64::MAX,
                        scopes: Vec::new(),
                        token_type: "Bearer".to_string(),
                    },
                }),
            }),
            acoustid: Some(AcoustIdCredential {
                api_key: AUTH_SENTINEL_SECRETS[3].to_string(),
                user_api_key: AUTH_SENTINEL_SECRETS[4].to_string(),
            }),
        },
        cache: AuthCache {
            musicbrainz_identity: Some(CacheEntry {
                value: MusicBrainzIdentity { username: "alice".to_string() },
                expires_at_unix: u64::MAX,
            }),
        },
    };
    let path = workspace.join(".mediapm").join("auth.json");
    save_auth_file(&path, &auth).expect("seed auth file");
}

/// The banner a [`seed_auth_file`] workspace must print, in order.
///
/// Alphabetical by service label, the order `auth status` reports.
pub(crate) const SEEDED_AUTH_BANNER: [&str; 3] = [
    "\u{2192} AcoustID: logged in",
    "\u{2192} GitHub: logged in as octocat",
    "\u{2192} MusicBrainz: logged in as alice",
];

/// Renders a process output as a diagnostic naming both streams and the status.
pub(crate) fn describe(what: &str, output: &Output) -> String {
    format!(
        "{what}\nstatus: {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    )
}

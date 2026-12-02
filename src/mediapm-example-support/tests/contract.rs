//! Contract tests for the public `mediapm-example-support` surface.

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use clap::Parser;
use clap::error::ErrorKind;
use mediapm_cli::{AuthCommand, AuthService};
use mediapm_example_support::auth::AuthArgs;
use mediapm_example_support::{ExampleArgs, ExampleRoots, resolve_example_auth_file};
use mediapm_utils::temp::{ManagedTempDir, output_dir, remove_dir_all_with_retry};

#[derive(Debug, Parser)]
struct ExampleCli {
    #[command(flatten)]
    common: ExampleArgs,
}

fn try_parse_common(args: &[&str]) -> Result<ExampleCli, clap::Error> {
    ExampleCli::try_parse_from(args)
}

const OUTPUT_ENV: &str = "MEDIAPM_EXAMPLE_OUTPUT_ROOT";
const CACHE_ENV: &str = "MEDIAPM_EXAMPLE_CACHE_ROOT";
const AUTH_ENV: &str = "MEDIAPM_AUTH_FILE";
const ROOT_ENV_NAMES: &[&str] = &[OUTPUT_ENV, CACHE_ENV, AUTH_ENV];

static ENV_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

/// Serializes env mutation and restores the original values on drop.
struct EnvGuard {
    _lock: MutexGuard<'static, ()>,
    previous: Vec<(&'static str, Option<OsString>)>,
}

impl EnvGuard {
    fn clearing(names: &'static [&'static str]) -> Self {
        let lock = ENV_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let previous = names.iter().map(|name| (*name, std::env::var_os(name))).collect();
        for name in names {
            // SAFETY: this process-wide lock excludes every other env reader and writer in this test binary.
            unsafe { std::env::remove_var(name) };
        }
        Self { _lock: lock, previous }
    }

    fn set(name: &str, value: &Path) {
        // SAFETY: callers hold an `EnvGuard`, which owns the process-wide env lock.
        unsafe { std::env::set_var(name, value) };
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (name, previous) in &self.previous {
            // SAFETY: restoration happens before the guard releases the env lock.
            unsafe {
                match previous {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
        }
    }
}

/// A temp fixture with a `.git` marker above an example crate.
struct RepoFixture {
    _root: ManagedTempDir,
    repo_root: PathBuf,
    example_manifest_dir: PathBuf,
}

impl RepoFixture {
    fn new() -> Self {
        let root = output_dir().expect("repo fixture root");
        let repo_root = root.path().to_path_buf();
        fs::create_dir(repo_root.join(".git")).expect("mock .git marker");
        let example_manifest_dir = repo_root.join("src").join("mediapm");
        fs::create_dir_all(&example_manifest_dir).expect("example manifest dir");
        Self { _root: root, repo_root, example_manifest_dir }
    }
}

fn example_dir_without_repo() -> ManagedTempDir {
    let dir = output_dir().expect("non-repo example fixture");
    fs::create_dir(dir.path().join("examples")).expect("examples dir in fixture");
    dir
}

#[test]
fn common_flags_are_flattenable_and_parse_each_explicit_value() {
    let parsed = try_parse_common(&[
        "example",
        "--workspace-root",
        "/fixtures/workspace",
        "--cache-root",
        "/fixtures/cache",
        "--auth-file",
        "/fixtures/auth.json",
        "--keep",
    ])
    .expect("explicit common flags");

    assert_eq!(parsed.common.workspace_root, Some(PathBuf::from("/fixtures/workspace")));
    assert_eq!(parsed.common.cache_root, Some(PathBuf::from("/fixtures/cache")));
    assert_eq!(parsed.common.auth_file, Some(PathBuf::from("/fixtures/auth.json")));
    assert!(parsed.common.keep);
}

#[test]
fn omitted_common_flags_are_none_or_false() {
    let parsed = try_parse_common(&["example"]).expect("omitted common flags");

    assert_eq!(parsed.common.workspace_root, None);
    assert_eq!(parsed.common.cache_root, None);
    assert_eq!(parsed.common.auth_file, None);
    assert!(!parsed.common.keep);
}

#[test]
fn unknown_common_flag_is_rejected() {
    let error = try_parse_common(&["example", "--not-a-common-flag"]).expect_err("unknown flag");
    assert_eq!(error.kind(), ErrorKind::UnknownArgument);
}

#[test]
fn explicit_roots_override_environment_values() {
    let _guard = EnvGuard::clearing(ROOT_ENV_NAMES);
    let fixture = output_dir().expect("fixture");
    let env_workspace = fixture.path().join("env-workspace");
    let env_cache = fixture.path().join("env-cache");
    let env_auth = fixture.path().join("env-auth.json");
    EnvGuard::set(OUTPUT_ENV, &env_workspace);
    EnvGuard::set(CACHE_ENV, &env_cache);
    EnvGuard::set(AUTH_ENV, &env_auth);

    let explicit_workspace = fixture.path().join("explicit-workspace");
    let explicit_cache = fixture.path().join("explicit-cache");
    let explicit_auth = fixture.path().join("explicit-auth.json");
    let parsed = try_parse_common(&[
        "example",
        "--workspace-root",
        explicit_workspace.to_str().expect("utf8 workspace"),
        "--cache-root",
        explicit_cache.to_str().expect("utf8 cache"),
        "--auth-file",
        explicit_auth.to_str().expect("utf8 auth"),
    ])
    .expect("explicit flags");
    let roots = ExampleRoots::resolve(&parsed.common, fixture.path()).expect("resolve roots");

    assert_eq!(roots.workspace_root, explicit_workspace);
    assert_eq!(roots.cache_root, explicit_cache);
    assert_eq!(roots.auth_file, explicit_auth);
}

#[test]
fn environment_roots_are_used_when_flags_are_absent() {
    let _guard = EnvGuard::clearing(ROOT_ENV_NAMES);
    let fixture = output_dir().expect("fixture");
    let env_workspace = fixture.path().join("env-workspace");
    let env_cache = fixture.path().join("env-cache");
    let env_auth = fixture.path().join("env-auth.json");
    EnvGuard::set(OUTPUT_ENV, &env_workspace);
    EnvGuard::set(CACHE_ENV, &env_cache);
    EnvGuard::set(AUTH_ENV, &env_auth);

    let parsed = try_parse_common(&["example"]).expect("no flags");
    let roots = ExampleRoots::resolve(&parsed.common, fixture.path()).expect("resolve roots");

    assert_eq!(roots.workspace_root, env_workspace);
    assert_eq!(roots.cache_root, env_cache);
    assert_eq!(roots.auth_file, env_auth);
}

#[test]
fn resolver_created_workspace_root_is_owned() {
    let _guard = EnvGuard::clearing(ROOT_ENV_NAMES);
    let manifest_dir = example_dir_without_repo();
    let parsed = try_parse_common(&["example", "--auth-file", "/fixtures/auth.json"])
        .expect("auth flag avoids the repo default");
    let roots = ExampleRoots::resolve(&parsed.common, manifest_dir.path()).expect("resolve roots");

    assert!(
        roots.owns_workspace(),
        "a resolver-created workspace is disposable and owned by this invocation"
    );
}

#[test]
fn explicit_workspace_root_is_not_owned() {
    let _guard = EnvGuard::clearing(ROOT_ENV_NAMES);
    let fixture = output_dir().expect("fixture");
    let explicit = fixture.path().join("explicit-workspace");
    let parsed = try_parse_common(&[
        "example",
        "--workspace-root",
        explicit.to_str().expect("utf8 workspace"),
        "--auth-file",
        "/fixtures/auth.json",
    ])
    .expect("explicit workspace flag");
    let roots = ExampleRoots::resolve(&parsed.common, fixture.path()).expect("resolve roots");

    assert!(
        !roots.owns_workspace(),
        "--workspace-root belongs to the caller and must never be removed by an example"
    );
}

#[test]
fn environment_workspace_root_is_not_owned() {
    let _guard = EnvGuard::clearing(ROOT_ENV_NAMES);
    let fixture = output_dir().expect("fixture");
    let env_workspace = fixture.path().join("env-workspace");
    EnvGuard::set(OUTPUT_ENV, &env_workspace);
    EnvGuard::set(AUTH_ENV, &fixture.path().join("env-auth.json"));
    let parsed = try_parse_common(&["example"]).expect("no flags");
    let roots = ExampleRoots::resolve(&parsed.common, fixture.path()).expect("resolve roots");

    assert!(
        !roots.owns_workspace(),
        "MEDIAPM_EXAMPLE_OUTPUT_ROOT belongs to the caller and must never be removed"
    );
}

#[test]
fn created_roots_use_role_prefixes_and_are_removed_on_drop() {
    let _guard = EnvGuard::clearing(ROOT_ENV_NAMES);
    let manifest_dir = example_dir_without_repo();
    let parsed = try_parse_common(&["example", "--auth-file", "/fixtures/auth.json"])
        .expect("auth flag avoids the repo default");
    let roots = ExampleRoots::resolve(&parsed.common, manifest_dir.path()).expect("resolve roots");
    let workspace = roots.workspace_root.clone();
    let cache = roots.cache_root.clone();
    let workspace_name = workspace.file_name().expect("workspace name").to_string_lossy();
    let cache_name = cache.file_name().expect("cache name").to_string_lossy();

    assert!(workspace_name.starts_with("mediapm-output-"), "workspace name: {workspace_name}");
    assert!(cache_name.starts_with("mediapm-cache-"), "cache name: {cache_name}");

    drop(roots);

    assert!(!workspace.exists(), "created workspace must be removed on drop");
    assert!(!cache.exists(), "created cache must be removed on drop");
}

#[test]
fn auth_file_defaults_to_the_repo_local_path_for_an_in_repo_workspace() {
    let _guard = EnvGuard::clearing(ROOT_ENV_NAMES);
    let fixture = RepoFixture::new();
    let workspace = fixture.repo_root.join("examples").join("outputs");
    let parsed = try_parse_common(&[
        "example",
        "--workspace-root",
        workspace.to_str().expect("utf8 workspace"),
    ])
    .expect("workspace flag");
    let roots = ExampleRoots::resolve(&parsed.common, &fixture.example_manifest_dir)
        .expect("resolve roots inside repo");

    assert_eq!(roots.auth_file, fixture.repo_root.join(".mediapm").join("auth.json"));
    assert!(!roots.auth_file.starts_with(&workspace));
}

#[test]
fn example_auth_file_defaults_to_the_repo_local_file_without_a_workspace_root() {
    let _guard = EnvGuard::clearing(ROOT_ENV_NAMES);
    let fixture = RepoFixture::new();

    let resolved = resolve_example_auth_file(None, &fixture.example_manifest_dir)
        .expect("a discovered repo supplies the repo-local default");

    assert_eq!(resolved, fixture.repo_root.join(".mediapm").join("auth.json"));
}

#[test]
fn example_auth_file_env_value_is_used_outside_a_repo() {
    let _guard = EnvGuard::clearing(ROOT_ENV_NAMES);
    let manifest_dir = example_dir_without_repo();
    let env_auth = manifest_dir.path().join("credentials").join("auth.json");
    EnvGuard::set(AUTH_ENV, &env_auth);

    let resolved = resolve_example_auth_file(None, manifest_dir.path())
        .expect("the env var does not need a discoverable repo");

    assert_eq!(resolved, env_auth);
}

#[test]
fn example_auth_file_explicit_flag_wins_over_env() {
    let _guard = EnvGuard::clearing(ROOT_ENV_NAMES);
    let manifest_dir = example_dir_without_repo();
    EnvGuard::set(AUTH_ENV, &manifest_dir.path().join("env-auth.json"));
    let explicit = manifest_dir.path().join("explicit-auth.json");

    let resolved = resolve_example_auth_file(Some(&explicit), manifest_dir.path())
        .expect("an explicit path needs neither env nor repo");

    assert_eq!(resolved, explicit);
}

#[test]
fn no_auth_example_roots_resolve_without_a_credentials_path() {
    let _guard = EnvGuard::clearing(ROOT_ENV_NAMES);
    let manifest_dir = example_dir_without_repo();
    let parsed = try_parse_common(&["example"]).expect("no flags");

    let roots = ExampleRoots::resolve_without_auth(&parsed.common, manifest_dir.path())
        .expect("no-auth examples need no flag, env var, or repo");

    assert_eq!(parsed.common.auth_file, None, "the fixture has no auth flag");
    assert_eq!(roots.auth_file, roots.workspace_root.join(".mediapm").join("auth.json"));
}

#[test]
fn auth_file_is_required_when_no_repo_root_is_discoverable() {
    let _guard = EnvGuard::clearing(ROOT_ENV_NAMES);
    let manifest_dir = example_dir_without_repo();
    let parsed = try_parse_common(&["example"]).expect("no flags");

    let error = ExampleRoots::resolve(&parsed.common, manifest_dir.path())
        .expect_err("without repo root, env, or flag there is no auth default");
    let message = error.to_string();
    assert!(message.contains("--auth-file"), "error must name the flag: {message}");
    assert!(message.contains("MEDIAPM_AUTH_FILE"), "error must name the env var: {message}");
}

#[test]
fn auth_file_is_required_when_workspace_is_outside_the_repo() {
    let _guard = EnvGuard::clearing(ROOT_ENV_NAMES);
    let fixture = RepoFixture::new();
    let outside = output_dir().expect("outside workspace");
    let parsed = try_parse_common(&[
        "example",
        "--workspace-root",
        outside.path().to_str().expect("utf8 outside workspace"),
    ])
    .expect("workspace flag");

    let error = ExampleRoots::resolve(&parsed.common, &fixture.example_manifest_dir)
        .expect_err("a repo root outside the workspace does not supply a default");

    assert!(error.to_string().contains("--auth-file"));
}

const KEEP_CHILD_TOKEN_ENV: &str = "MEDIAPM_EXAMPLE_SUPPORT_KEEP_CHILD_TOKEN";

fn child_value<'a>(stdout: &'a str, key: &str) -> &'a str {
    stdout
        .lines()
        .find_map(|line| line.strip_prefix(key))
        .unwrap_or_else(|| panic!("child did not report {key}: {stdout}"))
}

fn run_keep_child() {
    let parsed = try_parse_common(&["example", "--keep", "--auth-file", "/fixtures/auth.json"])
        .expect("keep flag");
    let roots = ExampleRoots::resolve(&parsed.common, Path::new("/fixtures/no-repo"))
        .expect("resolve roots for keep");
    println!("WORKSPACE={}", roots.workspace_root.display());
    println!("CACHE={}", roots.cache_root.display());
    drop(roots);
}

#[test]
fn keep_preserves_created_roots_and_prints_them() {
    if std::env::var_os(KEEP_CHILD_TOKEN_ENV).is_some() {
        run_keep_child();
        return;
    }

    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).expect("clock").as_nanos();
    let token = format!("{}:{nanos}", std::process::id());
    let output = Command::new(std::env::current_exe().expect("test binary"))
        .arg("--exact")
        .arg("keep_preserves_created_roots_and_prints_them")
        .arg("--nocapture")
        .env(KEEP_CHILD_TOKEN_ENV, token)
        .env_remove(OUTPUT_ENV)
        .env_remove(CACHE_ENV)
        .env_remove(AUTH_ENV)
        .output()
        .expect("spawn keep child");
    assert!(output.status.success(), "child failed: {}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8(output.stdout).expect("utf8 child stdout");
    let workspace = PathBuf::from(child_value(&stdout, "WORKSPACE="));
    let cache = PathBuf::from(child_value(&stdout, "CACHE="));
    let workspace_existed = workspace.exists();
    let cache_existed = cache.exists();
    let workspace_line =
        format!("mediapm example workspace root retained: {}", workspace.display());
    let cache_line = format!("mediapm example cache root retained: {}", cache.display());
    let lines_present = stdout.lines().any(|line| line == workspace_line)
        && stdout.lines().any(|line| line == cache_line);

    // Clean up before asserting so a failed assertion never leaks the retained roots.
    remove_dir_all_with_retry(&workspace).expect("remove retained workspace");
    remove_dir_all_with_retry(&cache).expect("remove retained cache");

    assert!(workspace_existed, "keep must preserve the workspace: {stdout}");
    assert!(cache_existed, "keep must preserve the cache: {stdout}");
    assert!(lines_present, "keep must print both retained paths: {stdout}");
}

fn assert_auth_command(label: &str, command: &AuthCommand) {
    match label {
        "musicbrainz-login" => {
            assert!(matches!(
                command,
                AuthCommand::Login { service: AuthService::Musicbrainz, callback_port: None }
            ));
        }
        "musicbrainz-status" => {
            assert!(matches!(
                command,
                AuthCommand::Status { service: Some(AuthService::Musicbrainz) }
            ));
        }
        "musicbrainz-logout" => {
            assert!(matches!(command, AuthCommand::Logout { service: AuthService::Musicbrainz }));
        }
        "acoustid-login" => {
            assert!(matches!(
                command,
                AuthCommand::Login { service: AuthService::Acoustid, callback_port: None }
            ));
        }
        "acoustid-status" => {
            assert!(matches!(
                command,
                AuthCommand::Status { service: Some(AuthService::Acoustid) }
            ));
        }
        "acoustid-logout" => {
            assert!(matches!(command, AuthCommand::Logout { service: AuthService::Acoustid }));
        }
        other => panic!("unknown auth fixture label: {other}"),
    }
}

#[test]
fn auth_args_parse_all_six_service_action_pairs() {
    let cases = [
        ("musicbrainz-login", &["auth", "login", "musicbrainz"][..]),
        ("musicbrainz-status", &["auth", "status", "musicbrainz"][..]),
        ("musicbrainz-logout", &["auth", "logout", "musicbrainz"][..]),
        ("acoustid-login", &["auth", "login", "acoustid"][..]),
        ("acoustid-status", &["auth", "status", "acoustid"][..]),
        ("acoustid-logout", &["auth", "logout", "acoustid"][..]),
    ];

    for (label, argv) in cases {
        let (offline, command) = AuthArgs::try_parse_from(argv).expect("auth argv").into_parts();
        assert!(!offline, "{label} must default to online");
        assert_auth_command(label, &command);
    }
}

#[test]
fn auth_offline_flag_is_returned_by_into_parts() {
    let (offline, command) = AuthArgs::try_parse_from(["auth", "--offline", "status", "acoustid"])
        .expect("offline auth argv")
        .into_parts();

    assert!(offline);
    assert!(matches!(command, AuthCommand::Status { service: Some(AuthService::Acoustid) }));
}

#[test]
fn auth_offline_flag_trailing_form_is_accepted() {
    let (offline, command) = AuthArgs::try_parse_from(["auth", "status", "acoustid", "--offline"])
        .expect("offline auth argv")
        .into_parts();
    assert!(offline);
    assert!(matches!(command, AuthCommand::Status { service: Some(AuthService::Acoustid) }));

    let (offline, command) = AuthArgs::try_parse_from(["auth", "login", "acoustid", "--offline"])
        .expect("offline auth argv")
        .into_parts();
    assert!(offline);
    assert!(matches!(
        command,
        AuthCommand::Login { service: AuthService::Acoustid, callback_port: None }
    ));

    let (offline, command) = AuthArgs::try_parse_from(["auth", "logout", "acoustid", "--offline"])
        .expect("offline auth argv")
        .into_parts();
    assert!(offline);
    assert!(matches!(command, AuthCommand::Logout { service: AuthService::Acoustid }));
}

#[test]
fn unknown_auth_service_is_rejected() {
    let error = AuthArgs::try_parse_from(["auth", "login", "bogus"])
        .expect_err("unknown service must not parse");
    assert_eq!(error.kind(), ErrorKind::InvalidValue);
}

#[test]
fn unknown_auth_action_is_rejected() {
    let error = AuthArgs::try_parse_from(["auth", "bogus", "musicbrainz"])
        .expect_err("unknown action must not parse");
    assert_eq!(error.kind(), ErrorKind::InvalidSubcommand);
}

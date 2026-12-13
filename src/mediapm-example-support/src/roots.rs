//! Resolution of example workspace, cache, and credential paths.
//!
//! Credentials default to the repo-root `.mediapm/auth.json` when neither
//! `--auth-file` nor `MEDIAPM_AUTH_FILE` is given; either overrides it, and the
//! repo default is accepted only while the workspace root is inside the repo.
//! `resolve_without_auth` uses the workspace's own `.mediapm/auth.json`
//! because it never reads credentials.

use std::io;
use std::path::{Path, PathBuf};

use mediapm_utils::temp::ManagedTempDir;

use crate::error::ExampleResult;

/// Env var overriding the example workspace root.
pub const OUTPUT_ROOT_ENV: &str = "MEDIAPM_EXAMPLE_OUTPUT_ROOT";
/// Env var overriding the user-level tool cache root for an example run.
pub const CACHE_ROOT_ENV: &str = "MEDIAPM_EXAMPLE_CACHE_ROOT";
/// Env var naming the credentials file shared by preflight and the service.
pub const AUTH_FILE_ENV: &str = "MEDIAPM_AUTH_FILE";

/// Paths and owned temp roots for one example invocation.
#[derive(Debug)]
pub struct ExampleRoots {
    /// Workspace root the example mutates.
    pub workspace_root: PathBuf,
    /// User-level tool cache root for this invocation.
    pub cache_root: PathBuf,
    /// Credentials file used by both preflight and the service.
    pub auth_file: PathBuf,
    /// Temp workspace root owned here, removed on drop unless retained.
    workspace_dir: Option<ManagedTempDir>,
    /// Temp cache root owned here, removed on drop unless retained.
    cache_dir: Option<ManagedTempDir>,
    /// Retention bit from `--keep`.
    keep: bool,
}

impl ExampleRoots {
    /// Whether the workspace root was created by this invocation and may be removed.
    ///
    /// An explicit flag or `MEDIAPM_EXAMPLE_OUTPUT_ROOT` belongs to the caller:
    /// examples may write their generated files there but must never delete it.
    #[must_use]
    pub fn owns_workspace(&self) -> bool {
        self.workspace_dir.is_some()
    }

    /// Resolves roots from flags, env overrides, and the example's manifest dir.
    ///
    /// `example_manifest_dir` must come from the calling example's
    /// `env!("CARGO_MANIFEST_DIR")`: it anchors discovery of the repo that owns
    /// the default credentials path. A discovered repo supplies a default only
    /// when the resolved workspace root is inside it.
    ///
    /// # Errors
    ///
    /// Returns an error when a path cannot be made absolute, a temp root cannot
    /// be created, or no auth file can be resolved from flag, env, or repo.
    pub fn resolve(args: &crate::ExampleArgs, example_manifest_dir: &Path) -> ExampleResult<Self> {
        let (workspace_root, workspace_dir) = resolve_root(
            args.workspace_root.as_deref(),
            OUTPUT_ROOT_ENV,
            mediapm_utils::temp::output_dir,
        )?;
        let (cache_root, cache_dir) = resolve_root(
            args.cache_root.as_deref(),
            CACHE_ROOT_ENV,
            mediapm_utils::temp::cache_dir,
        )?;
        let auth_file =
            resolve_auth_file(args.auth_file.as_deref(), &workspace_root, example_manifest_dir)?;

        Ok(Self {
            workspace_root,
            cache_root,
            auth_file,
            workspace_dir,
            cache_dir,
            keep: args.keep,
        })
    }

    /// Resolves workspace and cache roots for examples that never use credentials.
    ///
    /// Root resolution matches [`Self::resolve`]: explicit flag, env var, then a
    /// role-prefixed temp dir. The auth path is the workspace's own `.mediapm/auth.json`;
    /// no flag, env var, repo discovery, or workspace-inside-repo check is needed.
    /// `example_manifest_dir` is accepted for parity with [`Self::resolve`] and is
    /// deliberately unused.
    ///
    /// # Errors
    ///
    /// Returns an error when a root cannot be made absolute or a temp root
    /// cannot be created.
    pub fn resolve_without_auth(
        args: &crate::ExampleArgs,
        _example_manifest_dir: &Path,
    ) -> ExampleResult<Self> {
        let (workspace_root, workspace_dir) = resolve_root(
            args.workspace_root.as_deref(),
            OUTPUT_ROOT_ENV,
            mediapm_utils::temp::output_dir,
        )?;
        let (cache_root, cache_dir) = resolve_root(
            args.cache_root.as_deref(),
            CACHE_ROOT_ENV,
            mediapm_utils::temp::cache_dir,
        )?;
        let auth_file = workspace_root.join(".mediapm").join("auth.json");

        Ok(Self {
            workspace_root,
            cache_root,
            auth_file,
            workspace_dir,
            cache_dir,
            keep: args.keep,
        })
    }
}

impl Drop for ExampleRoots {
    fn drop(&mut self) {
        if !self.keep {
            return;
        }
        if let Some(dir) = self.workspace_dir.take() {
            println!("mediapm example workspace root retained: {}", dir.path().display());
            // `ManagedTempDir::drop` would remove a kept root; the example is
            // asking for it to survive this process.
            std::mem::forget(dir);
        }
        if let Some(dir) = self.cache_dir.take() {
            println!("mediapm example cache root retained: {}", dir.path().display());
            std::mem::forget(dir);
        }
    }
}

/// Resolves one root from an explicit flag, then an env var, then a fresh temp dir.
fn resolve_root(
    explicit: Option<&Path>,
    env_name: &str,
    create: impl FnOnce() -> io::Result<ManagedTempDir>,
) -> io::Result<(PathBuf, Option<ManagedTempDir>)> {
    if let Some(path) = explicit {
        return Ok((std::path::absolute(path)?, None));
    }
    if let Some(value) = std::env::var_os(env_name) {
        return Ok((std::path::absolute(Path::new(&value))?, None));
    }
    let dir = create()?;
    Ok((dir.path().to_path_buf(), Some(dir)))
}

/// Resolves the credentials file from explicit flag, env var, or repo default.
///
/// Unlike [`ExampleRoots::resolve`], the default does not depend on a workspace
/// root: examples that keep their own disposable root still read the credentials
/// written by the repo-root login commands.
///
/// # Errors
///
/// Returns an error when a path cannot be made absolute, or when no flag, env
/// var, or discoverable repo supplies a file.
pub fn resolve_example_auth_file(
    explicit: Option<&Path>,
    example_manifest_dir: &Path,
) -> ExampleResult<PathBuf> {
    Ok(auth_file_source(explicit, example_manifest_dir)?.into_path())
}

/// One resolved credentials path, with its origin retained for the workspace check.
enum AuthFileSource {
    Explicit(PathBuf),
    Env(PathBuf),
    RepoDefault { repo_root: PathBuf, path: PathBuf },
}

impl AuthFileSource {
    fn into_path(self) -> PathBuf {
        match self {
            Self::Explicit(path) | Self::Env(path) | Self::RepoDefault { path, .. } => path,
        }
    }
}

/// Reads the flag, env var, and repo once for both resolution entry points.
fn auth_file_source(
    explicit: Option<&Path>,
    example_manifest_dir: &Path,
) -> ExampleResult<AuthFileSource> {
    if let Some(path) = explicit {
        return Ok(AuthFileSource::Explicit(std::path::absolute(path)?));
    }
    if let Some(value) = std::env::var_os(AUTH_FILE_ENV) {
        return Ok(AuthFileSource::Env(std::path::absolute(Path::new(&value))?));
    }
    let Some(repo_root) = find_repo_root(example_manifest_dir) else {
        return Err(missing_auth_error());
    };
    Ok(AuthFileSource::RepoDefault {
        path: repo_root.join(".mediapm").join("auth.json"),
        repo_root,
    })
}

/// Resolves the credentials file for an example that owns its workspace root.
///
/// The repo default is accepted only inside the repo; an explicit flag or env
/// value works anywhere.
fn resolve_auth_file(
    explicit: Option<&Path>,
    workspace_root: &Path,
    example_manifest_dir: &Path,
) -> ExampleResult<PathBuf> {
    match auth_file_source(explicit, example_manifest_dir)? {
        AuthFileSource::RepoDefault { repo_root, path } => {
            if !workspace_root.starts_with(&repo_root) {
                return Err(missing_auth_error());
            }
            Ok(path)
        }
        source => Ok(source.into_path()),
    }
}

/// Finds the nearest ancestor of the example manifest dir with a `.git` entry.
fn find_repo_root(example_manifest_dir: &Path) -> Option<PathBuf> {
    let start = std::path::absolute(example_manifest_dir).ok()?;
    start.ancestors().find(|ancestor| ancestor.join(".git").exists()).map(Path::to_path_buf)
}

/// Builds the actionable error for an unresolved credentials file.
fn missing_auth_error() -> Box<dyn std::error::Error> {
    Box::new(io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("no auth file configured: pass --auth-file or set {AUTH_FILE_ENV}"),
    ))
}

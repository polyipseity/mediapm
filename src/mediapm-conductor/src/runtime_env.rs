//! Runtime `.env` management for conductor execution contexts.
//!
//! Conductor supports loading zero or more dotenv files in specified order.
//! The default convention uses two colocated files under the resolved
//! `runtime_storage_paths.conductor_dir` root:
//! - `.env`: user-authored environment variables,
//! - `.env.generated`: machine-generated runtime variables.
//!
//! Loaded variable names are returned so callers can inherit them into
//! executable tool environments.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::fs;
use std::path::{Path, PathBuf};

use crate::ToolRuntime;
use crate::env_registry::{EnvVarEntry, EnvVarGroup};
use crate::error::ConductorError;
use crate::provision::PAYLOAD_DIR_NAME;
use crate::provision::helpers::sanitize_tool_id;

/// User-authored runtime dotenv file name under one conductor directory root.
pub const RUNTIME_DOTENV_FILE_NAME: &str = ".env";
/// Machine-generated runtime dotenv file name under one conductor directory root.
pub const RUNTIME_DOTENV_GENERATED_FILE_NAME: &str = ".env.generated";
/// Reference-only example env file name under one conductor directory root.
pub const RUNTIME_DOTENV_EXAMPLE_FILE_NAME: &str = ".env.example";

/// Canonical generated `.env.generated` template for conductor runtime roots.
const RUNTIME_DOTENV_GENERATED_TEMPLATE: &str = concat!(
    "# conductor generated runtime variables\n",
    "#\n",
    "# this file is managed by tooling. manual edits may be overwritten.\n",
);

/// Returns the canonical `.env` path for one conductor runtime root.
#[must_use]
pub fn runtime_dotenv_path(conductor_dir: &Path) -> PathBuf {
    conductor_dir.join(RUNTIME_DOTENV_FILE_NAME)
}

/// Returns the canonical `.env.generated` path for one conductor runtime root.
#[must_use]
pub fn runtime_generated_dotenv_path(conductor_dir: &Path) -> PathBuf {
    conductor_dir.join(RUNTIME_DOTENV_GENERATED_FILE_NAME)
}

/// Ensures runtime dotenv files exist and the reference example is current.
///
/// `.env` is seeded from `registry` when absent (comments only: the user
/// banner plus the registry's grouped entries); `.env.generated` keeps its
/// tooling template; and `.env.example` is written at the end of every call,
/// change-detected, so a refresh regenerates the reference file from the
/// registry instead of leaving a stale one behind.
///
/// Each seed is published through a sibling temporary, so a reader never opens
/// half a template. A seed happens only when its file is absent, so an existing
/// user file is never replaced.
///
/// # Errors
///
/// Returns [`ConductorError`] when directory creation, file reads, or file
/// writes fail.
pub fn ensure_runtime_env_files(
    conductor_dir: &Path,
    registry: &[EnvVarEntry],
) -> Result<(), ConductorError> {
    ensure_runtime_env_files_at(
        &runtime_dotenv_path(conductor_dir),
        &runtime_generated_dotenv_path(conductor_dir),
        &conductor_dir.join(RUNTIME_DOTENV_EXAMPLE_FILE_NAME),
        registry,
    )
}

/// Ensures runtime dotenv files exist at explicit paths and refreshes the
/// reference example.
///
/// This honors configured `env_file`/`env_generated_file` paths instead of
/// deriving them from a runtime root.
///
/// # Errors
///
/// Returns [`ConductorError`] when directory creation, file reads, or file
/// writes fail.
pub fn ensure_runtime_env_files_at(
    dotenv_path: &Path,
    generated_dotenv_path: &Path,
    example_path: &Path,
    registry: &[EnvVarEntry],
) -> Result<(), ConductorError> {
    for parent in [dotenv_path.parent(), generated_dotenv_path.parent(), example_path.parent()]
        .into_iter()
        .flatten()
    {
        fs::create_dir_all(parent).map_err(|source| ConductorError::Io {
            operation: "creating conductor runtime environment directory".to_string(),
            path: parent.to_path_buf(),
            source,
        })?;
    }

    if !dotenv_path.exists() {
        mediapm_utils::fs::write_bytes_atomically(
            dotenv_path,
            render_env_seed(registry).as_bytes(),
        )
        .map_err(|source| ConductorError::Io {
            operation: "writing conductor runtime .env template".to_string(),
            path: dotenv_path.to_path_buf(),
            source,
        })?;
    }

    if !generated_dotenv_path.exists() {
        mediapm_utils::fs::write_bytes_atomically(
            generated_dotenv_path,
            RUNTIME_DOTENV_GENERATED_TEMPLATE.as_bytes(),
        )
        .map_err(|source| ConductorError::Io {
            operation: "writing conductor runtime .env.generated template".to_string(),
            path: generated_dotenv_path.to_path_buf(),
            source,
        })?;
    }

    write_env_example_at(example_path, registry)?;

    Ok(())
}

/// Fixed header every `.env.example` carries.
///
/// The `# @generated` line marks the file as tool-owned, and the second
/// line states what it is before the third tells the reader not to edit it:
/// the file is regenerated on every runtime refresh, so an edit would not
/// survive the next sync.
const ENV_EXAMPLE_BANNER: &str = concat!(
    "# @generated\n",
    "# example runtime environment variables — reference only.\n",
    "# do not edit this file; it is regenerated on every runtime refresh.\n",
);

/// Writes the reference `.env.example` for one runtime root.
///
/// # Errors
///
/// Returns [`ConductorError`] when directory creation, the change-detection
/// read, or the atomic write fails.
pub fn write_env_example(
    conductor_dir: &Path,
    registry: &[EnvVarEntry],
) -> Result<(), ConductorError> {
    write_env_example_at(&conductor_dir.join(RUNTIME_DOTENV_EXAMPLE_FILE_NAME), registry)
}

/// Writes the reference `.env.example` to an explicit path.
///
/// The file is comments only: the `ENV_EXAMPLE_BANNER` banner, a blank line, then
/// one `# ── <group> ──` section per [`EnvVarGroup`] in declaration order
/// with each registry entry rendered as `# NAME=default` and its doc on the
/// next line. The write is change-detected: identical bytes are left untouched.
///
/// # Errors
///
/// Returns [`ConductorError`] when directory creation, the change-detection
/// read, or the atomic write fails.
pub fn write_env_example_at(
    example_path: &Path,
    registry: &[EnvVarEntry],
) -> Result<(), ConductorError> {
    if let Some(parent) = example_path.parent() {
        fs::create_dir_all(parent).map_err(|source| ConductorError::Io {
            operation: "creating conductor runtime environment directory".to_string(),
            path: parent.to_path_buf(),
            source,
        })?;
    }
    let content = render_env_example(registry);
    match fs::read(example_path) {
        Ok(existing) if existing == content.as_bytes() => return Ok(()),
        Ok(_) => {}
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(ConductorError::Io {
                operation: "reading conductor runtime .env.example".to_string(),
                path: example_path.to_path_buf(),
                source,
            });
        }
    }
    mediapm_utils::fs::write_bytes_atomically(example_path, content.as_bytes()).map_err(
        |source| ConductorError::Io {
            operation: "writing conductor runtime .env.example".to_string(),
            path: example_path.to_path_buf(),
            source,
        },
    )?;
    Ok(())
}

/// Renders the complete `.env.example` body for one registry: the fixed
/// banner, a blank line, then the grouped sections
/// ([`render_registry_sections`]).
fn render_env_example(registry: &[EnvVarEntry]) -> String {
    let mut content = String::from(ENV_EXAMPLE_BANNER);
    content.push('\n');
    content.push_str(&render_registry_sections(registry));
    content
}

/// Renders the grouped section body shared by `.env.example` and the `.env`
/// seed: one `# ── <group> ──` header per non-empty [`EnvVarGroup`], in the
/// enum's declaration order, followed by that group's entries as
/// `# NAME=default` plus a `#   <doc>` line. Groups with no entries render
/// no header. Deterministic for a given registry: the group order is fixed
/// and entries within a group keep their registry order.
fn render_registry_sections(registry: &[EnvVarEntry]) -> String {
    let mut content = String::new();
    let mut first_group = true;
    for group in [
        EnvVarGroup::Core,
        EnvVarGroup::CliPaths,
        EnvVarGroup::Timeouts,
        EnvVarGroup::Concurrency,
        EnvVarGroup::DebugSeams,
        EnvVarGroup::Upstream,
        EnvVarGroup::TestOnly,
        EnvVarGroup::ToolGenerated,
    ] {
        if !registry.iter().any(|entry| entry.group == group) {
            continue;
        }
        if !first_group {
            content.push('\n');
        }
        first_group = false;
        let _ = writeln!(content, "# ── {group} ──");
        for entry in registry.iter().filter(|entry| entry.group == group) {
            let _ = writeln!(content, "# {}={}", entry.name, entry.default);
            let _ = writeln!(content, "#   {}", entry.doc);
        }
    }
    content
}

/// User-authored banner every seeded `.env` carries: the header block of the
/// template this seed replaced. `.env` is seeded only when absent, so an
/// existing user file is never rewritten and keeps the banner it was seeded
/// with; after a wording change an existing file can therefore show an older
/// banner than a fresh seed. That divergence is accepted: the file is
/// user-owned, and its banner is a comment, not a value mediapm reads.
const RUNTIME_DOTENV_SEED_BANNER: &str = concat!(
    "# conductor runtime environment variables\n",
    "#\n",
    "# user-authored values go here. this file is loaded automatically by\n",
    "# conductor before state/workflow operations.\n",
    "#\n",
);

/// Renders the seeded `.env` body for one registry: the user banner, then
/// the grouped sections shared with `.env.example`.
///
/// Every line is a comment or blank, so a seeded file is inert until the
/// user uncomments a value — the seed never assigns a default itself.
fn render_env_seed(registry: &[EnvVarEntry]) -> String {
    let mut content = String::from(RUNTIME_DOTENV_SEED_BANNER);
    content.push_str(&render_registry_sections(registry));
    content
}

/// Loads one dotenv file into the process environment when it exists.
///
/// Existing process env values are overridden by values from the file.
///
/// # Errors
///
/// Returns [`ConductorError`] when the file cannot be read or parsed.
pub fn load_runtime_dotenv(path: &Path) -> Result<Vec<String>, ConductorError> {
    let names = read_dotenv_variable_names(path)?;
    if path.exists() {
        dotenvy::from_path_override(path).map_err(|source| {
            ConductorError::Workflow(format!(
                "loading conductor runtime dotenv file '{}' failed: {source}",
                path.display()
            ))
        })?;
    }
    Ok(names)
}

/// Loads conductor runtime dotenv files in specified order.
///
/// Each file name is resolved relative to `conductor_dir`. Later files
/// override earlier values. An empty list loads nothing (returns empty names).
/// Returned names preserve declaration order with case-insensitive
/// de-duplication.
///
/// # Errors
///
/// Returns [`ConductorError`] when any dotenv file cannot be read or parsed.
pub fn load_runtime_env_files(
    conductor_dir: &Path,
    file_names: &[&str],
) -> Result<Vec<String>, ConductorError> {
    let mut inherited_names = Vec::new();

    for file_name in file_names {
        let path = conductor_dir.join(file_name);
        let names = read_dotenv_variable_names(&path)?;
        for name in &names {
            append_unique_env_var_name(&mut inherited_names, name);
        }

        if path.exists() {
            dotenvy::from_path_override(&path).map_err(|source| {
                ConductorError::Workflow(format!(
                    "loading conductor runtime dotenv file '{}' failed: {source}",
                    path.display()
                ))
            })?;
        }
    }

    Ok(inherited_names)
}

/// Returns the default env file names in load order.
#[must_use]
pub fn default_runtime_env_file_names() -> &'static [&'static str] {
    &[RUNTIME_DOTENV_FILE_NAME, RUNTIME_DOTENV_GENERATED_FILE_NAME]
}

/// Reads dotenv variable names from one file without mutating process env.
fn read_dotenv_variable_names(path: &Path) -> Result<Vec<String>, ConductorError> {
    if !path.exists() {
        return Ok(Vec::new());
    }

    let mut names = Vec::new();
    let iter = dotenvy::from_path_iter(path).map_err(|source| {
        ConductorError::Workflow(format!(
            "parsing conductor runtime dotenv file '{}' failed: {source}",
            path.display()
        ))
    })?;

    for entry in iter {
        let (name, _value) = entry.map_err(|source| {
            ConductorError::Workflow(format!(
                "parsing conductor runtime dotenv assignment in '{}' failed: {source}",
                path.display()
            ))
        })?;
        append_unique_env_var_name(&mut names, &name);
    }

    Ok(names)
}

/// Appends one env-var name with trimming and case-insensitive de-duplication.
fn append_unique_env_var_name(target: &mut Vec<String>, raw_name: &str) {
    let trimmed = raw_name.trim();
    if trimmed.is_empty() {
        return;
    }

    if target.iter().any(|existing| existing.eq_ignore_ascii_case(trimmed)) {
        return;
    }

    target.push(trimmed.to_string());
}

/// Canonical conductor `.gitignore` content for the runtime root.
///
/// Created at startup to keep generated dotenv files and the instance-key
/// secret out of version control.
pub const CONDUCTOR_GITIGNORE_CONTENT: &str = concat!(
    "/.env\n",
    "/.env.example\n",
    "/.env.generated\n",
    "/instance-key-secret.hex\n",
    "/outputs/\n",
);

/// Canonical `# @generated` header for `.env.generated` files.
///
/// Used by `write_generated_dotenv()` when overwriting the generated env file.
pub const RUNTIME_DOTENV_GENERATED_HEADER: &str = concat!(
    "# @generated\n",
    "# managed runtime environment variables.\n",
    "# do not edit manually; values may be rewritten during sync.\n\n",
);

/// Helper: strips the `@hash` suffix from a tool key, returning the plain tool id.
///
/// Also strips the mediapm reserved namespace prefix (`mediapm.tools.`) so
/// env var names stay stable across the R38 key-shape migration.
#[must_use]
fn strip_tool_key_hash(tool_key: &str) -> &str {
    let without_hash = tool_key.split('@').next().unwrap_or(tool_key);
    without_hash.strip_prefix("mediapm.tools.").unwrap_or(without_hash)
}

/// Derives the binary-entry env var name from an already-uppercased tool id
/// and a content-map key.
///
/// Keys shaped `{os}/` (a directory entry) map to a `_DIR` var; keys shaped
/// `{os}/{rest}` map to the bare binary var — except arch-segmented
/// directory keys (`{os}/{arch}/`, produced by dual-arch OS slots such as
/// ffmpeg's macOS chain), which are directories too and resolve to `_DIR`.
/// Returns `(env_var_name, key)` tuple.
#[must_use]
fn content_key_to_env_name<'a>(tool_id_upper: &str, key: &'a str) -> (String, &'a str) {
    let mut parts = key.splitn(2, '/');
    let os = parts.next().unwrap_or("");
    let rest = parts.next().unwrap_or("");
    let os_upper = os.to_uppercase();
    if rest.is_empty() || rest.ends_with('/') {
        (format!("MEDIAPM_{tool_id_upper}_{os_upper}_DIR"), key)
    } else {
        (format!("MEDIAPM_{tool_id_upper}_{os_upper}"), key)
    }
}

/// Renders one dotenv value as a double-quoted literal with escapes.
#[must_use]
fn render_dotenv_quoted_value(value: &str) -> String {
    let escaped = value
        .replace("\\\\", "\\\\\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t");
    format!("\"{escaped}\"")
}

/// Returns the directory a tool's payload is materialized into.
///
/// This is the layout `ProvisionCache::materialize` writes and the generated
/// dotenv reads: `<tools_base_dir>/<sanitized conductor tool id>/payload`. One
/// function answers it because a step that stages from a payload reads the same
/// directory the provisioner filled.
///
/// The directory is materialized on demand, so it may not exist until a step
/// that runs the tool needs it; see [`write_generated_dotenv`] for the lifetime
/// of the paths derived from it.
#[must_use]
pub fn provisioned_payload_dir(tools_base_dir: &Path, conductor_tool_id: &str) -> PathBuf {
    tools_base_dir.join(sanitize_tool_id(conductor_tool_id)).join(PAYLOAD_DIR_NAME)
}

/// Overwrites `.env.generated` with the canonical header and tool binary path
/// entries derived from tool runtimes' content maps.
///
/// For each tool runtime entry, iterates content-map keys. Always emits a
/// `_DIR` env var pointing to the OS directory. When the key is a binary
/// entry (has a filename part), it also emits the non-`_DIR` binary
/// env var. A dedup set prevents duplicate `_DIR` entries for the same
/// tool+OS.
///
/// # Tool id contract
///
/// `tool_runtimes` keys are **mediapm conductor tool ids**: the `tools` map
/// keys of the generated conductor document, `{name}@{content_map_hash}` when
/// the runtime content map is non-empty, bare `{name}` when empty. Env var
/// names derive from the plain mediapm tool id (any `@hash` suffix stripped),
/// keeping names hash-free. Path values point to
/// `<tools_base_dir>/<sanitize_tool_id(conductor_tool_id)>/payload/<key>`,
/// matching the [`crate::provision::ProvisionCache`] deployment layout
/// (`tools_dir/<sanitized_conductor_tool_id>/payload/`).
/// All paths are resolved to absolute before writing.
///
/// # Path lifetime
///
/// The written paths name where a payload *will* be materialized, not files
/// that already exist: there is no proactive extraction at sync time, so an
/// entry is absent until the first step that runs the tool materializes it
/// through [`ProvisionCache::materialize`](crate::provision::ProvisionCache::materialize).
/// Once materialized, the path stays valid while the running step's payload
/// guard holds the entry's shared lock (a prune or expiry sweep cannot remove
/// an entry in use) and may be reclaimed after the tool has gone unused for
/// the cache TTL. A consumer that reads one of these paths outside a step that
/// runs the tool is reading a path nothing guarantees yet.
///
/// # Errors
///
/// Returns [`ConductorError`] when path resolution or file writes fail.
pub fn write_generated_dotenv(
    generated_dotenv_path: &Path,
    tools_base_dir: &Path,
    tool_runtimes: &BTreeMap<String, ToolRuntime>,
) -> Result<(), ConductorError> {
    if let Some(parent) = generated_dotenv_path.parent() {
        fs::create_dir_all(parent).map_err(|source| ConductorError::Io {
            operation: "creating generated runtime dotenv directory".to_string(),
            path: parent.to_path_buf(),
            source,
        })?;
    }
    let generated_path = generated_dotenv_path.to_path_buf();
    let mut content = String::from(RUNTIME_DOTENV_GENERATED_HEADER);

    for (tool_id, runtime) in tool_runtimes {
        let plain_tool_id = strip_tool_key_hash(tool_id);
        let tool_id_upper = plain_tool_id.to_uppercase().replace(['-', '.'], "_");
        // Filesystem dir name must match `ProvisionCache::materialize`'s
        // `tools_dir.join(sanitize_tool_id(tool_id))` — the conductor tool id,
        // not the plain mediapm tool id.
        let payload_dir = provisioned_payload_dir(tools_base_dir, tool_id);
        let mut emitted_dirs: BTreeSet<&str> = BTreeSet::new();

        for key in runtime.content_map.keys() {
            // `deps/` is a reserved prefix for inlined same-step dependency
            // payloads (see `mediapm` sync: `deps/<dep_id>/<key>`). These
            // companion paths are content-map-relative and deliberately not
            // exposed as env vars — skipping the whole key suppresses both
            // the `_DIR` and binary entries.
            if key.starts_with("deps/") {
                continue;
            }
            // The payload README is documentation at the payload root, not an
            // OS asset: it names no OS slot, so it gets no `_DIR` or binary
            // entry. It is the one content-map key outside every OS slot.
            if key == crate::tools::PAYLOAD_README_FILE_NAME {
                continue;
            }
            let mut parts = key.splitn(2, '/');
            let os = parts.next().unwrap_or("");

            // Always emit the _DIR entry pointing to the OS directory.
            let dir_env_name = format!("MEDIAPM_{}_{}_DIR", tool_id_upper, os.to_uppercase());
            if emitted_dirs.insert(os) {
                let dir_key = format!("{os}/");
                let dir_path = payload_dir.join(&dir_key);
                let dir_value = std::path::absolute(&dir_path)
                    .map_err(|e| ConductorError::Io {
                        operation: "resolving absolute path for .env.generated dir entry".into(),
                        path: dir_path,
                        source: e,
                    })?
                    .to_string_lossy()
                    .to_string();
                let _ =
                    writeln!(content, "{dir_env_name}={}", render_dotenv_quoted_value(&dir_value));
            }

            // If this is a binary entry, also emit the binary env var.
            // Arch-segmented directory keys (`{os}/{arch}/`, dual-arch OS
            // slots) are directories, not binaries: they only contributed
            // the `_DIR` entry above and never a bare binary var.
            let rest = parts.next().unwrap_or("");
            if !rest.is_empty() && !rest.ends_with('/') {
                let (env_name, _env_key) = content_key_to_env_name(&tool_id_upper, key);
                let bin_path = payload_dir.join(key);
                let env_value = std::path::absolute(&bin_path)
                    .map_err(|e| ConductorError::Io {
                        operation: "resolving absolute path for .env.generated binary entry".into(),
                        path: bin_path,
                        source: e,
                    })?
                    .to_string_lossy()
                    .to_string();
                let _ = writeln!(content, "{env_name}={}", render_dotenv_quoted_value(&env_value));
            }
        }
    }

    mediapm_utils::fs::write_bytes_atomically(&generated_path, content.as_bytes()).map_err(
        |source| ConductorError::Io {
            operation: "writing generated runtime dotenv values".to_string(),
            path: generated_path,
            source,
        },
    )
}

/// Ensures a `.gitignore` exists in the conductor runtime root.
///
/// Creates the file with [`CONDUCTOR_GITIGNORE_CONTENT`] if it does not
/// already exist. Existing files are never overwritten.
///
/// # Errors
///
/// Returns [`ConductorError`] when directory creation or file writes fail.
pub fn ensure_runtime_gitignore(conductor_dir: &Path) -> Result<(), ConductorError> {
    let gitignore_path = conductor_dir.join(".gitignore");
    if gitignore_path.exists() {
        return Ok(());
    }
    mediapm_utils::fs::write_bytes_atomically(
        &gitignore_path,
        CONDUCTOR_GITIGNORE_CONTENT.as_bytes(),
    )
    .map_err(|source| ConductorError::Io {
        operation: "writing conductor runtime .gitignore".to_string(),
        path: gitignore_path,
        source,
    })?;
    Ok(())
}

/// Appends extra entries to the conductor runtime root `.gitignore`.
///
/// Deduplicates per line: each non-empty line `extra` names that the file
/// already holds is skipped, and only missing lines are added (each
/// terminated by a newline). Per-line rather than per-block, because a
/// caller's block may repeat an entry the file already lists beside entries
/// it does not (a mediapm construction extend carrying the example line next
/// to new cache entries), where a block-level containment check would append
/// the whole block and duplicate the shared line.
///
/// The merged managed entry block stays sorted: a root written before an
/// entry existed gets it in its sorted place rather than at the end, and
/// extending the same block twice leaves the file byte-identical. Only entries
/// this function manages are reordered: every other line, including comments,
/// blank lines, and a user's negation patterns, keeps its place and order,
/// because `.gitignore` order is semantic (a negation only overrides what
/// precedes it).
///
/// # Errors
///
/// Returns [`ConductorError`] when file reads or writes fail.
pub fn extend_runtime_gitignore(conductor_dir: &Path, extra: &str) -> Result<(), ConductorError> {
    let gitignore_path = conductor_dir.join(".gitignore");
    // Ensure the base file exists first.
    ensure_runtime_gitignore(conductor_dir)?;
    let content = fs::read_to_string(&gitignore_path).map_err(|source| ConductorError::Io {
        operation: "reading conductor runtime .gitignore".to_string(),
        path: gitignore_path.clone(),
        source,
    })?;
    // Entries this function owns: the canonical block plus the caller's block.
    // Any other line belongs to the user and is never rewritten.
    let managed: std::collections::BTreeSet<&str> = CONDUCTOR_GITIGNORE_CONTENT
        .lines()
        .chain(extra.lines())
        .filter(|line| !line.is_empty())
        .collect();
    let mut entries: std::collections::BTreeSet<String> =
        content.lines().filter(|line| managed.contains(line)).map(ToOwned::to_owned).collect();
    entries.extend(managed.iter().map(|entry| (*entry).to_owned()));

    let mut new_content = String::new();
    let mut wrote_entries = false;
    for line in content.lines() {
        if managed.contains(line) {
            if !wrote_entries {
                for entry in &entries {
                    new_content.push_str(entry);
                    new_content.push('\n');
                }
                wrote_entries = true;
            }
        } else {
            new_content.push_str(line);
            new_content.push('\n');
        }
    }
    if !wrote_entries {
        for entry in &entries {
            new_content.push_str(entry);
            new_content.push('\n');
        }
    }
    if new_content == content {
        return Ok(());
    }
    mediapm_utils::fs::write_bytes_atomically(&gitignore_path, new_content.as_bytes()).map_err(
        |source| ConductorError::Io {
            operation: "extending conductor runtime .gitignore".to_string(),
            path: gitignore_path,
            source,
        },
    )?;
    Ok(())
}

/// Discovers the project root by walking up from the current working directory.
///
/// Looks for a `conductor.ncl` (or `mediapm.ncl`) file to determine the
/// project boundary. Falls back to the current working directory when no
/// marker is found.
///
/// # Errors
///
/// Returns [`ConductorError`] when the current working directory cannot be
/// resolved.
pub fn discover_project_root() -> Result<PathBuf, ConductorError> {
    let cwd = std::env::current_dir().map_err(|source| ConductorError::Io {
        operation: "resolving current working directory".to_string(),
        path: PathBuf::from("."),
        source,
    })?;

    let mut current = Some(cwd.as_path());
    while let Some(dir) = current {
        if dir.join("conductor.ncl").exists() || dir.join("mediapm.ncl").exists() {
            return Ok(dir.to_path_buf());
        }
        current = dir.parent();
    }

    // Fallback: return the original cwd
    Ok(cwd)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::env_registry::{compose_env_registry, env_registry};

    /// The reference example's ignore line must appear exactly once no
    /// matter which path wrote the `.gitignore`: the conductor CLI boot
    /// extends with the full content, a mediapm construction extends with
    /// its extra block carrying the same line, and both may run repeatedly
    /// over a base that already lists it.
    #[test]
    fn runtime_gitignore_lists_env_example_exactly_once_on_every_path() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        fs::create_dir_all(&conductor_dir).expect("create conductor dir");

        ensure_runtime_gitignore(&conductor_dir).expect("ensure_runtime_gitignore");
        let base = fs::read_to_string(conductor_dir.join(".gitignore")).expect("read .gitignore");
        assert!(
            base.contains("/.env.example"),
            "CONDUCTOR_GITIGNORE_CONTENT must list /.env.example\ncontent:\n{base}"
        );

        // Construction path: a mediapm-style extra block that carries the
        // example line alongside entries the base does not have yet.
        let mediapm_extra = "/.env.example\n/cache/\n/tools/\n";
        extend_runtime_gitignore(&conductor_dir, mediapm_extra).expect("extend mediapm extra");
        extend_runtime_gitignore(&conductor_dir, mediapm_extra).expect("re-extend mediapm extra");

        // Conductor CLI boot path: extend with the full content, twice.
        extend_runtime_gitignore(&conductor_dir, CONDUCTOR_GITIGNORE_CONTENT)
            .expect("extend conductor content");
        extend_runtime_gitignore(&conductor_dir, CONDUCTOR_GITIGNORE_CONTENT)
            .expect("re-extend conductor content");

        let content =
            fs::read_to_string(conductor_dir.join(".gitignore")).expect("read .gitignore");
        for entry in ["/.env.example", "/cache/", "/tools/"] {
            let count = content.matches(entry).count();
            assert_eq!(
                count, 1,
                "{entry} must appear exactly once, got {count}\ncontent:\n{content}"
            );
        }
    }

    /// The instance-key secret is generated beside the conductor state file,
    /// so a fresh runtime root's gitignore must exclude it before the first
    /// boot writes the bytes.
    #[test]
    fn runtime_gitignore_excludes_the_instance_key_secret() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        fs::create_dir_all(&conductor_dir).expect("create conductor dir");

        ensure_runtime_gitignore(&conductor_dir).expect("ensure_runtime_gitignore");
        let content =
            fs::read_to_string(conductor_dir.join(".gitignore")).expect("read .gitignore");
        assert!(
            content.contains("/instance-key-secret.hex"),
            "CONDUCTOR_GITIGNORE_CONTENT must exclude the secret\ncontent:\n{content}"
        );
    }

    /// One ensure call owns the runtime root's three env files: the `.env`
    /// seed and the `.env.example` reference both come from the passed
    /// registry (so a refresh regenerates the example), while
    /// `.env.generated` keeps its tooling template. A hand-modified example
    /// must be restored on the next ensure — regeneration, not append.
    #[test]
    fn ensure_runtime_env_files_seeds_pair_and_example_from_the_registry() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        let registry = compose_env_registry(&[env_registry()]);

        ensure_runtime_env_files(&conductor_dir, &registry).expect("ensure runtime env files");

        let seed = fs::read_to_string(conductor_dir.join(".env")).expect("read .env");
        assert!(
            seed.contains("# MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS=900"),
            "seed is not registry-driven:\n{seed}"
        );
        let example = fs::read_to_string(conductor_dir.join(".env.example")).expect("read example");
        assert!(
            example.contains("do not edit this file; it is regenerated on every runtime refresh."),
            "example banner missing:\n{example}"
        );

        fs::write(conductor_dir.join(".env.example"), "# tampered\n").expect("tamper example");
        ensure_runtime_env_files(&conductor_dir, &registry).expect("re-ensure runtime env files");
        let restored =
            fs::read_to_string(conductor_dir.join(".env.example")).expect("read restored example");
        assert!(
            restored.contains("do not edit this file;"),
            "example was not regenerated:\n{restored}"
        );
        assert!(!restored.contains("# tampered"), "tampered line survived");
        assert!(
            conductor_dir.join(".env.generated").exists(),
            ".env.generated must still be seeded"
        );
    }

    /// The `.env` seed must stay comments-only so a user can open it and
    /// fill values in: the old template's user banner survives verbatim and
    /// every registry entry renders commented with its code default, never
    /// as a live assignment.
    #[test]
    fn render_env_seed_is_all_comments_with_banner_and_entries() {
        let seed = render_env_seed(&compose_env_registry(&[env_registry()]));
        assert!(
            seed.contains("user-authored values go here. this file is loaded automatically by"),
            "user banner missing:\n{seed}"
        );
        assert!(
            seed.contains("# MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS=900"),
            "registry entry missing:\n{seed}"
        );
        for line in seed.lines() {
            assert!(
                line.starts_with('#') || line.is_empty(),
                "seed must be comments only, found a live line: {line}\n{seed}"
            );
        }
    }

    /// `.env.example` is reference material: it must carry the fixed
    /// `# @generated` banner (including the do-not-edit line) and every
    /// registry entry rendered as a commented `# NAME=default` line with its
    /// doc underneath, so a reader can copy a default without editing it.
    #[test]
    fn write_env_example_renders_the_banner_and_registry_entries() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        write_env_example(dir.path(), &compose_env_registry(&[env_registry()]))
            .expect("write_env_example");
        let content =
            fs::read_to_string(dir.path().join(".env.example")).expect("read .env.example");
        assert!(content.starts_with("# @generated\n"));
        assert!(
            content.contains("do not edit this file; it is regenerated on every runtime refresh."),
            "banner missing:\n{content}"
        );
        assert!(
            content.contains("# MEDIAPM_CONDUCTOR_EXECUTABLE_TIMEOUT_SECS=900"),
            "registry entry missing:\n{content}"
        );
    }

    /// Change-detection is what keeps a refresh churn-free: a second write
    /// with identical bytes must leave the file alone, so its mtime does not
    /// move. The write path publishes through a sibling temporary and a
    /// rename, which replaces the file and stamps it anew, so an unchanged
    /// mtime is observable proof the skip branch ran.
    #[test]
    fn write_env_example_leaves_identical_bytes_untouched() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let registry = compose_env_registry(&[env_registry()]);
        write_env_example(dir.path(), &registry).expect("first write");
        let example_path = dir.path().join(".env.example");
        let before = fs::metadata(&example_path).expect("stat after first write");
        let mtime_before = before.modified().expect("mtime after first write");

        write_env_example(dir.path(), &registry).expect("second write");

        let after = fs::metadata(&example_path).expect("stat after second write");
        let mtime_after = after.modified().expect("mtime after second write");
        assert_eq!(
            mtime_after, mtime_before,
            "identical bytes must be left on disk; the file was rewritten"
        );
    }

    #[test]
    fn ensure_runtime_gitignore_creates_file() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        fs::create_dir_all(&conductor_dir).expect("create conductor dir");

        ensure_runtime_gitignore(&conductor_dir).expect("ensure_runtime_gitignore");
        let gitignore_path = conductor_dir.join(".gitignore");
        assert!(gitignore_path.exists(), ".gitignore should exist");
        let content = fs::read_to_string(&gitignore_path).expect("read .gitignore");
        assert!(content.contains("/.env"), ".gitignore should contain /.env\ncontent:\n{content}");
        assert!(
            content.contains("/.env.generated"),
            ".gitignore should contain /.env.generated\ncontent:\n{content}"
        );
    }

    #[test]
    fn ensure_runtime_gitignore_no_overwrite() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        let gitignore_path = conductor_dir.join(".gitignore");
        fs::write(&gitignore_path, "# custom\n").expect("write custom .gitignore");

        ensure_runtime_gitignore(&conductor_dir).expect("ensure_runtime_gitignore");
        let content = fs::read_to_string(&gitignore_path).expect("read .gitignore");
        assert_eq!(content, "# custom\n", "custom .gitignore should be preserved");
    }

    #[test]
    fn extend_runtime_gitignore_appends() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        fs::create_dir_all(&conductor_dir).expect("create conductor dir");

        // First create the base gitignore.
        ensure_runtime_gitignore(&conductor_dir).expect("ensure_runtime_gitignore");
        // Then extend with extra entries.
        extend_runtime_gitignore(&conductor_dir, "/cache/\n/tools/\n")
            .expect("extend_runtime_gitignore");

        let content =
            fs::read_to_string(conductor_dir.join(".gitignore")).expect("read .gitignore");
        assert!(
            content.contains("/cache/"),
            ".gitignore should contain /cache/\ncontent:\n{content}"
        );
        assert!(
            content.contains("/tools/"),
            ".gitignore should contain /tools/\ncontent:\n{content}"
        );
        assert!(
            content.contains("/.env"),
            ".gitignore should still contain original entries\ncontent:\n{content}"
        );
    }

    #[test]
    fn extend_runtime_gitignore_no_duplicate() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        fs::create_dir_all(&conductor_dir).expect("create conductor dir");

        ensure_runtime_gitignore(&conductor_dir).expect("ensure_runtime_gitignore");
        extend_runtime_gitignore(&conductor_dir, "/cache/\n/tools/\n")
            .expect("extend_runtime_gitignore first");
        extend_runtime_gitignore(&conductor_dir, "/cache/\n/tools/\n")
            .expect("extend_runtime_gitignore second");

        let content =
            fs::read_to_string(conductor_dir.join(".gitignore")).expect("read .gitignore");
        // /cache/ and /tools/ should appear exactly once each.
        let cache_count = content.matches("/cache/").count();
        let tools_count = content.matches("/tools/").count();
        assert_eq!(
            cache_count, 1,
            "/cache/ should appear exactly once, got {cache_count}\ncontent:\n{content}"
        );
        assert_eq!(
            tools_count, 1,
            "/tools/ should appear exactly once, got {tools_count}\ncontent:\n{content}"
        );
    }

    /// An upgraded root gets a new entry in its sorted place, not at the end,
    /// and a repeated extend leaves the file byte-identical.
    #[test]
    fn extend_runtime_gitignore_keeps_entries_sorted_on_an_upgraded_root() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        let gitignore = conductor_dir.join(".gitignore");
        // A root written before `/outputs/` existed, in the old order.
        fs::write(&gitignore, "/.env\n/.env.example\n/.env.generated\n/instance-key-secret.hex\n")
            .expect("seed an upgraded .gitignore");

        extend_runtime_gitignore(&conductor_dir, CONDUCTOR_GITIGNORE_CONTENT)
            .expect("extend upgraded root");
        let content = fs::read_to_string(&gitignore).expect("read .gitignore");
        assert_eq!(
            content, CONDUCTOR_GITIGNORE_CONTENT,
            "the merge must insert the missing entry in sorted order"
        );

        extend_runtime_gitignore(&conductor_dir, CONDUCTOR_GITIGNORE_CONTENT)
            .expect("re-extend upgraded root");
        assert_eq!(
            fs::read_to_string(&gitignore).expect("read .gitignore"),
            content,
            "a repeated extend must not rewrite or reorder the file"
        );
    }

    /// A user's own lines and negation patterns keep their place and order;
    /// only the managed block is sorted and deduplicated.
    #[test]
    fn extend_runtime_gitignore_leaves_user_lines_and_negations_in_place() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        fs::create_dir_all(&conductor_dir).expect("create conductor dir");
        ensure_runtime_gitignore(&conductor_dir).expect("ensure_runtime_gitignore");
        let gitignore = conductor_dir.join(".gitignore");
        let user_block = "/local-notes/\n!/local-notes/keep.txt\n";
        let mut seeded = fs::read_to_string(&gitignore).expect("read .gitignore");
        seeded.push_str(user_block);
        fs::write(&gitignore, seeded).expect("seed user lines");

        extend_runtime_gitignore(&conductor_dir, "/auth.json\n/cache/\n")
            .expect("extend with mediapm entries");
        let content = fs::read_to_string(&gitignore).expect("read .gitignore");
        let expected = concat!(
            "/.env\n",
            "/.env.example\n",
            "/.env.generated\n",
            "/auth.json\n",
            "/cache/\n",
            "/instance-key-secret.hex\n",
            "/outputs/\n",
            "/local-notes/\n",
            "!/local-notes/keep.txt\n",
        );
        assert_eq!(content, expected, "user lines must survive in place and order");

        extend_runtime_gitignore(&conductor_dir, "/auth.json\n/cache/\n")
            .expect("re-extend with mediapm entries");
        assert_eq!(
            fs::read_to_string(&gitignore).expect("read .gitignore"),
            content,
            "a repeated extend must leave the file byte-identical"
        );
    }

    #[test]
    fn ensure_runtime_gitignore_wired_in_cli() {
        // This test validates that the CLI startup path creates the .gitignore.
        // We simulate the startup by calling the same functions ensure_conductor calls.
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let conductor_dir = dir.path().join(".conductor");
        fs::create_dir_all(&conductor_dir).expect("create conductor dir");

        // Call the same sequence as ensure_conductor.
        ensure_runtime_env_files(&conductor_dir, &compose_env_registry(&[env_registry()]))
            .expect("ensure_runtime_env_files");
        extend_runtime_gitignore(&conductor_dir, CONDUCTOR_GITIGNORE_CONTENT)
            .expect("extend_runtime_gitignore");

        let gitignore_path = conductor_dir.join(".gitignore");
        assert!(gitignore_path.exists(), ".gitignore should exist after startup sequence");
        let content = fs::read_to_string(&gitignore_path).expect("read .gitignore");
        assert!(content.contains("/.env"), ".gitignore should contain /.env\ncontent:\n{content}");
        assert!(
            content.contains("/.env.generated"),
            ".gitignore should contain /.env.generated\ncontent:\n{content}"
        );

        // Ensure the .env files exist too.
        assert!(
            conductor_dir.join(".env").exists(),
            ".env should exist after ensure_runtime_env_files"
        );
        assert!(
            conductor_dir.join(".env.generated").exists(),
            ".env.generated should exist after ensure_runtime_env_files"
        );
    }

    #[test]
    fn runtime_dotenv_generated_header_is_valid() {
        let header = RUNTIME_DOTENV_GENERATED_HEADER;
        assert!(
            header.starts_with("# @generated"),
            "header should start with # @generated\ngot:\n{header}"
        );
        assert!(!header.is_empty(), "header should not be empty");
    }

    // --- write_generated_dotenv tests ---

    /// Asserts that all non-comment, non-empty lines in the env file have
    /// absolute paths (start with `/` on unix, drive letter on Windows).
    fn assert_env_lines_have_absolute_paths(content: &str) {
        for line in content.lines() {
            if line.starts_with('#') || line.trim().is_empty() {
                continue;
            }
            if let Some((_name, value)) = line.split_once('=') {
                let raw = value.trim_matches('"');
                assert!(
                    raw.starts_with('/')
                        || raw.starts_with("\\\\")
                        || raw.chars().nth(1) == Some(':'),
                    "path must be absolute: {raw}"
                );
            }
        }
    }

    /// Normalizes path separators in dotenv content for portable assertions.
    ///
    /// `.env.generated` quotes values with escaped backslashes on Windows, so a
    /// literal path comparison must accept either separator form.
    fn normalize_env_separators(value: &str) -> String {
        value.replace("\\\\", "/").replace('\\', "/")
    }

    #[test]
    fn content_key_to_env_name_binary() {
        assert_eq!(
            content_key_to_env_name("YT_DLP", "linux/yt-dlp"),
            ("MEDIAPM_YT_DLP_LINUX".to_string(), "linux/yt-dlp"),
        );
    }

    #[test]
    fn content_key_to_env_name_dir() {
        assert_eq!(
            content_key_to_env_name("FFMPEG", "linux/"),
            ("MEDIAPM_FFMPEG_LINUX_DIR".to_string(), "linux/"),
        );
    }

    /// An arch-segmented directory key (dual-arch OS slot, e.g. ffmpeg's
    /// `macos/aarch64/`) is a directory, not a binary: it resolves to the
    /// OS-level `_DIR` var so both arch keys collapse to one name.
    #[test]
    fn content_key_to_env_name_arch_segmented_dir() {
        assert_eq!(
            content_key_to_env_name("FFMPEG", "macos/aarch64/"),
            ("MEDIAPM_FFMPEG_MACOS_DIR".to_string(), "macos/aarch64/"),
        );
    }

    #[test]
    fn strip_tool_key_hash_removes_suffix() {
        assert_eq!(strip_tool_key_hash("yt-dlp@abc123"), "yt-dlp");
        assert_eq!(strip_tool_key_hash("ffmpeg@deadbeef"), "ffmpeg");
    }

    #[test]
    fn strip_tool_key_hash_no_hash() {
        assert_eq!(strip_tool_key_hash("yt-dlp"), "yt-dlp");
        assert_eq!(strip_tool_key_hash("media-tagger"), "media-tagger");
    }

    #[test]
    fn content_key_to_env_name_strips_hash() {
        let plain = strip_tool_key_hash("yt-dlp@abc123");
        let tool_id_upper = plain.to_uppercase().replace(['-', '.'], "_");
        let (name, key) = content_key_to_env_name(&tool_id_upper, "linux/yt-dlp");
        assert_eq!(name, "MEDIAPM_YT_DLP_LINUX");
        assert!(!name.contains('@'), "env var name must not contain @");
        assert_eq!(key, "linux/yt-dlp");
    }

    #[test]
    fn write_generated_dotenv_header_only() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let runtimes = BTreeMap::new();
        write_generated_dotenv(&dir.path().join(".env.generated"), dir.path(), &runtimes)
            .expect("write should succeed");
        let content = std::fs::read_to_string(dir.path().join(".env.generated"))
            .expect("env file should be readable");
        assert_eq!(content, RUNTIME_DOTENV_GENERATED_HEADER);
    }

    #[test]
    fn write_generated_dotenv_binary_produces_dir_and_binary() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let tools_dir = dir.path().join("tools");
        let mut content_map = BTreeMap::new();
        content_map.insert("linux/yt-dlp".to_string(), "hash".to_string());
        let mut runtimes = BTreeMap::new();
        runtimes.insert(
            "yt-dlp@blake3:abc123".to_string(),
            ToolRuntime { content_map, ..ToolRuntime::default() },
        );
        write_generated_dotenv(&dir.path().join(".env.generated"), &tools_dir, &runtimes)
            .expect("write should succeed");
        let content = std::fs::read_to_string(dir.path().join(".env.generated"))
            .expect("env file should be readable");

        let tools_dir_str = tools_dir.to_string_lossy();
        // Path segment is the sanitized conductor tool id (`:` → `_`), and
        // env var names derive from the stripped plain mediapm tool id.
        let dir_line = format!(
            "MEDIAPM_YT_DLP_LINUX_DIR=\"{tools_dir_str}/yt-dlp@blake3_abc123/payload/linux/\""
        );
        let bin_line = format!(
            "MEDIAPM_YT_DLP_LINUX=\"{tools_dir_str}/yt-dlp@blake3_abc123/payload/linux/yt-dlp\""
        );

        let normalized_content = normalize_env_separators(&content);
        assert!(
            normalized_content.contains(&normalize_env_separators(&dir_line)),
            "env must contain _DIR entry\ncontent:\n{content}"
        );
        assert!(
            normalized_content.contains(&normalize_env_separators(&bin_line)),
            "env must contain binary entry\ncontent:\n{content}"
        );
        assert_env_lines_have_absolute_paths(&content);
    }

    /// The payload README is the one root-level content-map key: it is skipped
    /// rather than turned into a bogus `README.MD_DIR` entry pointing at a
    /// file as if it were a directory.
    #[test]
    fn write_generated_dotenv_skips_the_payload_readme() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let tools_dir = dir.path().join("tools");
        let mut content_map = BTreeMap::new();
        content_map.insert("linux/".to_string(), "h1".to_string());
        content_map.insert(crate::tools::PAYLOAD_README_FILE_NAME.to_string(), "h2".to_string());
        let mut runtimes = BTreeMap::new();
        runtimes.insert(
            "ffmpeg@blake3:def456".to_string(),
            ToolRuntime { content_map, ..ToolRuntime::default() },
        );
        write_generated_dotenv(&dir.path().join(".env.generated"), &tools_dir, &runtimes)
            .expect("write should succeed");
        let content = std::fs::read_to_string(dir.path().join(".env.generated"))
            .expect("env file should be readable");

        assert!(
            !content.contains("README"),
            "the payload README must not become an env var\ncontent:\n{content}"
        );
        assert!(content.contains("MEDIAPM_FFMPEG_LINUX_DIR="), "the OS asset is still emitted");
    }

    #[test]
    fn write_generated_dotenv_dir_produces_dir_only() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let tools_dir = dir.path().join("tools");
        let mut content_map = BTreeMap::new();
        content_map.insert("linux/".to_string(), "hash".to_string());
        let mut runtimes = BTreeMap::new();
        runtimes.insert(
            "ffmpeg@blake3:def456".to_string(),
            ToolRuntime { content_map, ..ToolRuntime::default() },
        );
        write_generated_dotenv(&dir.path().join(".env.generated"), &tools_dir, &runtimes)
            .expect("write should succeed");
        let content = std::fs::read_to_string(dir.path().join(".env.generated"))
            .expect("env file should be readable");

        let tools_dir_str = tools_dir.to_string_lossy();
        let dir_line = format!(
            "MEDIAPM_FFMPEG_LINUX_DIR=\"{tools_dir_str}/ffmpeg@blake3_def456/payload/linux/\""
        );
        let bin_var = "MEDIAPM_FFMPEG_LINUX=";

        let normalized_content = normalize_env_separators(&content);
        assert!(
            normalized_content.contains(&normalize_env_separators(&dir_line)),
            "env must contain _DIR entry\ncontent:\n{content}"
        );
        assert!(
            !content.contains(bin_var),
            "env must not contain binary env var\ncontent:\n{content}"
        );
        assert_env_lines_have_absolute_paths(&content);
    }

    #[test]
    fn write_generated_dotenv_mixed_os_produces_no_duplicate_dirs() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let tools_dir = dir.path().join("tools");
        let mut content_map = BTreeMap::new();
        content_map.insert("linux/yt-dlp".to_string(), "h1".to_string());
        content_map.insert("macos/yt-dlp".to_string(), "h2".to_string());
        let mut runtimes = BTreeMap::new();
        runtimes.insert(
            "yt-dlp@blake3:abc".to_string(),
            ToolRuntime { content_map, ..ToolRuntime::default() },
        );
        write_generated_dotenv(&dir.path().join(".env.generated"), &tools_dir, &runtimes)
            .expect("write should succeed");
        let content = std::fs::read_to_string(dir.path().join(".env.generated"))
            .expect("env file should be readable");

        let tools_dir_str = tools_dir.to_string_lossy();
        let segment = "yt-dlp@blake3_abc";
        let normalized_content = normalize_env_separators(&content);

        assert!(
            normalized_content.contains(&normalize_env_separators(&format!(
                "MEDIAPM_YT_DLP_LINUX_DIR=\"{tools_dir_str}/{segment}/payload/linux/\""
            ))),
            "missing linux _DIR entry"
        );
        assert!(
            normalized_content.contains(&normalize_env_separators(&format!(
                "MEDIAPM_YT_DLP_MACOS_DIR=\"{tools_dir_str}/{segment}/payload/macos/\""
            ))),
            "missing macos _DIR entry"
        );
        assert!(
            normalized_content.contains(&normalize_env_separators(&format!(
                "MEDIAPM_YT_DLP_LINUX=\"{tools_dir_str}/{segment}/payload/linux/yt-dlp\""
            ))),
            "missing linux binary entry"
        );
        assert!(
            normalized_content.contains(&normalize_env_separators(&format!(
                "MEDIAPM_YT_DLP_MACOS=\"{tools_dir_str}/{segment}/payload/macos/yt-dlp\""
            ))),
            "missing macos binary entry"
        );

        let dir_count = content.matches("_DIR=").count();
        assert_eq!(dir_count, 2, "expected exactly 2 _DIR entries, got {dir_count}");
        assert_env_lines_have_absolute_paths(&content);
    }

    #[test]
    fn write_generated_dotenv_skips_inlined_deps_keys() {
        // `deps/<dep_id>/<key>` entries (inlined same-step dependency payloads)
        // are content-map-relative companion paths and must NOT surface as
        // env vars — no `_DEPS_DIR`/`_DEPS` garbage, and own keys still emit.
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let tools_dir = dir.path().join("tools");
        let mut content_map = BTreeMap::new();
        content_map.insert("linux/yt-dlp".to_string(), "h1".to_string());
        content_map.insert("deps/ffmpeg/linux/ffmpeg".to_string(), "h2".to_string());
        content_map.insert("deps/deno/linux/deno".to_string(), "h3".to_string());
        let mut runtimes = BTreeMap::new();
        runtimes.insert(
            "yt-dlp@blake3:abc".to_string(),
            ToolRuntime { content_map, ..ToolRuntime::default() },
        );
        write_generated_dotenv(&dir.path().join(".env.generated"), &tools_dir, &runtimes)
            .expect("write should succeed");
        let content = std::fs::read_to_string(dir.path().join(".env.generated"))
            .expect("env file should be readable");

        // Own keys still emit their _DIR + binary entries.
        let tools_dir_str = tools_dir.to_string_lossy();
        let normalized_content = normalize_env_separators(&content);
        assert!(
            normalized_content.contains(&normalize_env_separators(&format!(
                "MEDIAPM_YT_DLP_LINUX_DIR=\"{tools_dir_str}/yt-dlp@blake3_abc/payload/linux/\""
            ))),
            "own _DIR entry must still emit\ncontent:\n{content}",
        );
        assert!(
            normalized_content.contains(&normalize_env_separators(&format!(
                "MEDIAPM_YT_DLP_LINUX=\"{tools_dir_str}/yt-dlp@blake3_abc/payload/linux/yt-dlp\""
            ))),
            "own binary entry must still emit\ncontent:\n{content}",
        );
        // Inlined deps keys emit nothing — no _DIR, no binary, no garbage.
        for garbage in ["_DEPS", "_COMPANIONS", "deps/ffmpeg", "deps/deno"] {
            assert!(
                !content.contains(garbage),
                "inlined deps key must not surface as env var '{garbage}'\ncontent:\n{content}",
            );
        }
    }

    #[test]
    fn write_generated_dotenv_uses_absolute_paths() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let tools_dir = dir.path().join("tools");
        let cwd = std::env::current_dir().expect("current dir");
        std::env::set_current_dir(dir.path()).expect("cd to tempdir");
        let content = {
            let mut content_map = BTreeMap::new();
            content_map.insert("linux/yt-dlp".to_string(), "hash".to_string());
            let mut runtimes = BTreeMap::new();
            runtimes.insert(
                "yt-dlp@blake3:abc123".to_string(),
                ToolRuntime { content_map, ..ToolRuntime::default() },
            );
            write_generated_dotenv(&dir.path().join(".env.generated"), &tools_dir, &runtimes)
                .expect("write should succeed");
            std::fs::read_to_string(dir.path().join(".env.generated")).expect("read .env.generated")
        };
        std::env::set_current_dir(&cwd).expect("restore cwd");
        assert_env_lines_have_absolute_paths(&content);
    }

    /// Every emitted env path must contain the `/{sanitize_tool_id(key)}/payload/`
    /// segment, matching `ProvisionCache::materialize`'s deployment layout for
    /// the conductor tool id (including bare ids and ids with reserved chars).
    #[test]
    fn write_generated_dotenv_path_segment_matches_provision_cache_layout() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let tools_dir = dir.path().join("tools");
        let mut content_map = BTreeMap::new();
        content_map.insert("linux/yt-dlp".to_string(), "h1".to_string());
        content_map.insert("macos/yt-dlp".to_string(), "h2".to_string());
        let mut runtimes = BTreeMap::new();
        runtimes.insert(
            "yt-dlp@blake3:abc".to_string(),
            ToolRuntime { content_map: content_map.clone(), ..ToolRuntime::default() },
        );
        runtimes.insert(
            "media-tagger".to_string(),
            ToolRuntime { content_map: content_map.clone(), ..ToolRuntime::default() },
        );
        runtimes.insert(
            "sd@blake3:abc?x*y".to_string(),
            ToolRuntime { content_map: content_map.clone(), ..ToolRuntime::default() },
        );
        write_generated_dotenv(&dir.path().join(".env.generated"), &tools_dir, &runtimes)
            .expect("write should succeed");
        let content = std::fs::read_to_string(dir.path().join(".env.generated"))
            .expect("env file should be readable");

        let tools_dir_str = tools_dir.to_string_lossy();
        let normalized_content = normalize_env_separators(&content);
        for key in runtimes.keys() {
            let segment = sanitize_tool_id(key);
            let expected = format!("{tools_dir_str}/{segment}/payload/");
            assert!(
                normalized_content.contains(&normalize_env_separators(&expected)),
                "env must contain the sanitized conductor tool id segment '{segment}'\ncontent:\n{content}"
            );
            assert!(
                normalized_content.contains(&normalize_env_separators(&format!(
                    "MEDIAPM_{}_LINUX_DIR=\"{expected}linux/\"",
                    strip_tool_key_hash(key).to_uppercase().replace(['-', '.'], "_")
                ))),
                "_DIR entry must point at the provision cache layout\ncontent:\n{content}"
            );
        }
        assert!(
            !normalized_content.contains("/yt-dlp/payload/"),
            "plain mediapm tool id must not be used in paths\ncontent:\n{content}"
        );
        assert_env_lines_have_absolute_paths(&content);
    }

    /// Env var names stay hash-free even when the runtime map is keyed by
    /// conductor tool ids that carry an `@hash` suffix.
    #[test]
    fn write_generated_dotenv_env_names_hash_free_with_conductor_keys() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let tools_dir = dir.path().join("tools");
        let mut content_map = BTreeMap::new();
        content_map.insert("linux/yt-dlp".to_string(), "hash".to_string());
        let mut runtimes = BTreeMap::new();
        runtimes.insert(
            "yt-dlp@blake3:abc123".to_string(),
            ToolRuntime { content_map, ..ToolRuntime::default() },
        );
        write_generated_dotenv(&dir.path().join(".env.generated"), &tools_dir, &runtimes)
            .expect("write should succeed");
        let content = std::fs::read_to_string(dir.path().join(".env.generated"))
            .expect("env file should be readable");

        for line in content.lines() {
            if line.starts_with('#') || line.trim().is_empty() {
                continue;
            }
            let (name, _value) = line.split_once('=').expect("KEY=VALUE line");
            assert!(!name.contains('@'), "env var name must not contain @: '{name}'");
            assert!(
                name == "MEDIAPM_YT_DLP_LINUX" || name == "MEDIAPM_YT_DLP_LINUX_DIR",
                "unexpected env var name: {name}"
            );
        }
    }
}

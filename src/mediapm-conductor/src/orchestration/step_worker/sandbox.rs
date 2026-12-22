//! Temporary sandbox directory management and tool content materialization.
//!
//! A step runs in a sandbox of its own under `{conductor_tmp_dir}/sandbox/`,
//! and its working directory is that sandbox under every staging strategy:
//! a tool that writes `downloads/x` writes it where the capture phase reads it.
//! What changes between strategies is where the *tool* comes from — copied out
//! of the CAS into the sandbox, linked into it from the provisioned tree, or
//! left in the provisioned tree and executed there.
//!
//! A directory key in the content map names a ZIP, and the provisioner unpacks
//! it once into the payload tree the entry owns. `in_place` and `hard_link`
//! read that unpacked tree and unpack nothing of their own, so a workflow of
//! sixteen steps over one tool extracts once; `copy` re-extracts the archive per
//! step, which is the cost the other two exist to remove.
//!
//! A strategy that reads the payload tree checks it before the step runs rather
//! than letting the command fail: `require_usable_payload_root` checks that the
//! directory derived from the tools root and the conductor tool id is a
//! directory, and that it holds every hash-valued content-map entry, naming the
//! tool and the path. A missing root reported as "command not found" would send
//! the reader to the tool instead of to the provisioner that did not fill it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use mediapm_cas::{CasApi, Hash};
use mediapm_conductor_builtin_archive;
use mediapm_utils::dir_gate::DirGate;

use crate::config::PayloadStaging;
use crate::error::ConductorError;
use crate::orchestration::protocol::UnifiedToolSpec;
use crate::orchestration::step_worker::StepCancellation;
use crate::provision::{ProvisionCache, ProvisionedTool, link_to_sandbox};

/// Creates a temporary sandbox directory for step execution.
///
/// The `create_dir_all` runs under `gate` so a shut-down facade cannot
/// recreate a sandbox under a runtime tmp tree its owner already removed.
pub(super) async fn create_sandbox(
    base_tmp_dir: &Path,
    instance_key: &Hash,
    gate: &Arc<DirGate>,
) -> Result<PathBuf, ConductorError> {
    let sandbox_root = base_tmp_dir.join("sandbox").join(sanitize_for_path(&instance_key.to_hex()));
    let target = sandbox_root.clone();
    gate.run(move || std::fs::create_dir_all(&target))
        .await
        .map_err(|source| ConductorError::io("create sandbox directory", &sandbox_root, source))?;
    Ok(sandbox_root)
}

/// Sanitizes a string for use as a path component.
pub(super) fn sanitize_for_path(s: &str) -> String {
    s.replace(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-', "_")
}

/// Removes the conductor runtime tmp tree for one workspace.
pub(crate) async fn remove_runtime_tmp_dir(conductor_tmp_dir: &Path) -> Result<(), ConductorError> {
    if !conductor_tmp_dir.is_dir() {
        return Ok(());
    }
    let path = conductor_tmp_dir.to_path_buf();
    tokio::task::spawn_blocking(move || {
        // The recording removal: a survivor here would otherwise reach the
        // janitor gate with an empty attribution log.
        mediapm_utils::temp::remove_managed_temp_root(&path)
            .map_err(|source| ConductorError::io("remove conductor runtime tmp dir", &path, source))
    })
    .await
    .map_err(|source| {
        ConductorError::io(
            "remove conductor runtime tmp dir join",
            conductor_tmp_dir,
            std::io::Error::other(source),
        )
    })?
}

/// Materializes tool content map entries into the sandbox directory.
///
/// Entries with a trailing-slash key (e.g. `./{os}/`) are treated as
/// uncompressed ZIP blobs that are unpacked into the corresponding sandbox
/// subdirectory.  File-level entries are written verbatim.
pub(super) async fn materialize_content_map<C: CasApi + Send + Sync>(
    cas: &C,
    content_map: &BTreeMap<String, String>,
    sandbox_dir: &Path,
    gate: &Arc<DirGate>,
) -> Result<(), ConductorError> {
    for (relative_path, value) in content_map {
        // Try to parse as hash; if it fails, treat as inline bytes.
        if let Ok(hash) = value.parse::<Hash>() {
            let data = cas.get(hash).await.map_err(ConductorError::Cas)?;
            let target_path = sandbox_dir.join(relative_path);

            if relative_path.ends_with('/') {
                // Trailing-slash key → hash is an uncompressed ZIP blob; unpack it.
                let data_for_zip = data.clone();
                let dest_dir = target_path.clone();
                let error_path = dest_dir.clone();
                gate.run(move || {
                    mediapm_conductor_builtin_archive::unpack_zip_bytes_to_directory(
                        &data_for_zip,
                        &dest_dir,
                    )
                    .map_err(std::io::Error::other)
                })
                .await
                .map_err(|source| ConductorError::io("unpack zip content", error_path, source))?;
            } else {
                // File-level entry: write bytes verbatim.
                crate::config::validate_sandbox_relative_path(
                    relative_path,
                    &format!("content map key '{relative_path}'"),
                )
                .map_err(ConductorError::Workflow)?;

                if let Some(parent) = target_path.parent() {
                    let parent_dir = parent.to_path_buf();
                    gate.run(move || std::fs::create_dir_all(&parent_dir)).await.map_err(
                        |source| {
                            ConductorError::io("create content parent directory", parent, source)
                        },
                    )?;
                }
                let content_path = target_path.clone();
                let bytes = data.clone();
                gate.run(move || std::fs::write(&content_path, &bytes)).await.map_err(
                    |source| ConductorError::io("write tool content", &target_path, source),
                )?;
            }
        }
        // Non-hash values are skipped (inline descriptions).
    }

    #[cfg(unix)]
    {
        crate::provision::helpers::ensure_payload_tree_user_execute_bits(sandbox_dir)?;
    }

    Ok(())
}

/// Makes the tool's payload available to a step under its declared strategy.
///
/// `copy` writes the content map into the sandbox, exactly as every step used
/// to; the other two read the tree the provisioner builds, so the cost of
/// staging is entries rather than bytes. That tree is materialized here, on
/// demand, from the content map the document declares: a tool no step runs is
/// never extracted, and a tool the first step runs is extracted once and then
/// served from the entry.
///
/// Returns the provision guard for a strategy that reads the tree. The guard
/// holds a shared lock on the entry, so the caller keeps it for as long as the
/// step runs and a prune or expiry sweep cannot remove a payload in use.
///
/// The working directory stays the sandbox in all three cases: only the
/// executable moves, and a tool that writes an output writes it where the
/// capture phase looks for it.
///
/// # Errors
///
/// Returns [`ConductorError::Workflow`] naming the tool and the path when a
/// strategy that needs a payload directory cannot use the derived one, or when
/// a content-map entry the payload must hold is absent from it.
/// Returns the copy, link, CAS, or provision failure when the staging itself
/// fails.
#[expect(
    clippy::too_many_arguments,
    reason = "the step execution seam threads CAS, the shared provision cache, the request, and cancellation explicitly rather than hiding them in a context struct"
)]
pub(super) async fn prepare_tool_payload<C: CasApi + Send + Sync + 'static>(
    cas: &Arc<C>,
    provision_cache: &ProvisionCache<C>,
    tool_spec: &UnifiedToolSpec,
    tool_call_id: &str,
    tools_dir: &Path,
    sandbox_dir: &Path,
    gate: &Arc<DirGate>,
    deadline: Option<Instant>,
    cancellation: &StepCancellation,
) -> Result<Option<ProvisionedTool>, ConductorError> {
    match tool_spec.payload_staging {
        PayloadStaging::Copy => {
            materialize_content_map(cas.as_ref(), &tool_spec.tool_content_map, sandbox_dir, gate)
                .await?;
            Ok(None)
        }
        PayloadStaging::InPlace => {
            let guard = materialize_payload_on_demand(
                provision_cache,
                tool_spec,
                tool_call_id,
                deadline,
                cancellation,
            )
            .await?;
            require_usable_payload_root(tool_spec, tool_call_id, tools_dir)?;
            Ok(guard)
        }
        PayloadStaging::HardLink => {
            let guard = materialize_payload_on_demand(
                provision_cache,
                tool_spec,
                tool_call_id,
                deadline,
                cancellation,
            )
            .await?;
            let Some(payload_root) =
                require_usable_payload_root(tool_spec, tool_call_id, tools_dir)?
            else {
                return Ok(guard);
            };
            let sandbox = sandbox_dir.to_path_buf();
            let root = payload_root.clone();
            let staged = gate
                .run(move || link_to_sandbox(&root, &sandbox).map_err(std::io::Error::other))
                .await
                .map_err(|source| source.to_string());
            staged.map_err(|detail| {
                ConductorError::Workflow(format!(
                    "tool '{}' could not link its payload from '{}' into the step sandbox: {}",
                    tool_call_id,
                    payload_root.display(),
                    detail,
                ))
            })?;
            Ok(guard)
        }
    }
}

/// Materializes a tool's payload tree from CAS the first time a step needs it.
///
/// The content map may carry inline descriptions beside hash entries; only the
/// entries that parse as hashes name bytes in the store, so only those are
/// handed to the provision cache (the same filtering the sync used when it
/// materialized every active tool ahead of time).
///
/// Returns `None` when the tool has no hash-valued payload entries: there is
/// nothing to extract and the staging checks decide what the step needs.
///
/// The cache is the one shared by every step of the run, so two concurrent
/// steps of the same tool deduplicate through its single-flight `pending` map
/// instead of each driving an extraction that serializes on the entry's
/// exclusive lock.
async fn materialize_payload_on_demand<C: CasApi + Send + Sync + 'static>(
    provision_cache: &ProvisionCache<C>,
    tool_spec: &UnifiedToolSpec,
    tool_call_id: &str,
    deadline: Option<Instant>,
    cancellation: &StepCancellation,
) -> Result<Option<ProvisionedTool>, ConductorError> {
    let content_map: BTreeMap<String, Hash> = tool_spec
        .tool_content_map
        .iter()
        .filter_map(|(key, value)| value.parse::<Hash>().ok().map(|hash| (key.clone(), hash)))
        .collect();
    if content_map.is_empty() {
        return Ok(None);
    }
    let materialize = provision_cache.materialize(tool_call_id, &content_map);
    let guard = race_materialization(materialize, deadline, cancellation).await?;
    Ok(Some(guard))
}

/// Awaits materialization under the step's deadline and cancellation.
///
/// The pre-dispatch deadline check cannot see inside a CAS fetch or an archive
/// extraction, so a materialization that outlives the run's deadline or a
/// shutdown would keep a worker busy after the caller gave up. Racing the
/// future drops it at the bound. Before the extraction is handed to the
/// blocking pool that releases whatever lock or permit the future held through
/// its own destructors; afterwards the extraction keeps running, and the pending
/// entry and concurrency permit are released when it ends.
async fn race_materialization<F>(
    materialize: F,
    deadline: Option<Instant>,
    cancellation: &StepCancellation,
) -> Result<ProvisionedTool, ConductorError>
where
    F: std::future::Future<Output = Result<ProvisionedTool, ConductorError>>,
{
    tokio::select! {
        biased;
        result = materialize => result,
        () = wait_until_deadline(deadline) => Err(ConductorError::RunDeadlineExceeded),
        () = cancellation.cancelled() => Err(ConductorError::Workflow(
            "tool payload materialization was cancelled by conductor shutdown".to_string(),
        )),
    }
}

/// Resolves at `deadline`, or never when the run has none.
async fn wait_until_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
        None => std::future::pending().await,
    }
}

/// Checks the payload directory a strategy that reads one depends on, and
/// answers it.
///
/// Answers `None` for a tool that declares no payload entries: there is nothing
/// to stage, because a builtin runs in process. A tool that does declare entries
/// gets the directory derived from `tools_dir` and its conductor tool id,
/// checked before the step runs rather than after: a missing directory that
/// surfaced as "command not found" would send the reader to the tool instead of
/// to the provisioner.
///
/// A content-map value is checked only when it parses as a hash. A value that
/// does not is an inline description rather than an entry in the payload, so
/// there is nothing under the root for it to name.
///
/// # Errors
///
/// Returns [`ConductorError::Workflow`] when the derived directory is not a
/// directory, or when a hash-valued content-map entry is missing from it.
fn require_usable_payload_root(
    tool_spec: &UnifiedToolSpec,
    tool_call_id: &str,
    tools_dir: &Path,
) -> Result<Option<PathBuf>, ConductorError> {
    if tool_spec.tool_content_map.is_empty() {
        return Ok(None);
    }
    let strategy = tool_spec.payload_staging.as_str();
    let payload_root = crate::runtime_env::provisioned_payload_dir(tools_dir, tool_call_id);
    if !payload_root.is_dir() {
        return Err(ConductorError::Workflow(format!(
            "tool '{}' stages its payload with '{strategy}' but its payload directory '{}' is not a \
             directory",
            tool_call_id,
            payload_root.display(),
        )));
    }
    for (key, value) in &tool_spec.tool_content_map {
        if value.parse::<Hash>().is_err() {
            continue;
        }
        let expected = payload_entry_path(&payload_root, key);
        let present = if key.ends_with('/') || key.ends_with('\\') {
            expected.is_dir()
        } else {
            expected.is_file()
        };
        if !present {
            return Err(ConductorError::Workflow(format!(
                "tool '{}' stages its payload from '{}', which does not hold the content-map \
                 entry '{}' (expected at '{}')",
                tool_call_id,
                payload_root.display(),
                key,
                expected.display(),
            )));
        }
    }
    Ok(Some(payload_root))
}

/// Resolves one content-map key inside a payload root.
///
/// A directory key ends in a separator and names the payload root itself when
/// the key carries no directory component, which is the `./` form the content
/// map uses for an archive that unpacks at the top of the tree.
fn payload_entry_path(payload_root: &Path, key: &str) -> PathBuf {
    let trimmed = key.trim_end_matches(['/', '\\']);
    if trimmed.is_empty() || trimmed == "." {
        return payload_root.to_path_buf();
    }
    payload_root.join(trimmed)
}

/// Resolves the executable of a command under the provisioned payload root.
///
/// Only the first part moves: it is the executable, and a document describes it
/// as a payload-relative path (`linux/ffmpeg`, or `deps/ffmpeg/linux/ffmpeg` for
/// an inlined companion) because the copy strategy once put it in the sandbox.
/// Companion paths in later parts are handled by
/// [`pre_qualify_payload_arguments`]; everything else is a flag, a resolved
/// input path, or an output path, and all of those resolve against the sandbox.
///
/// # Errors
///
/// Returns [`ConductorError::Workflow`] when the joined path is not a file: a
/// command part that names nothing inside the payload is a document defect, and
/// running it anyway would report it as the tool's failure.
pub(super) fn resolve_executable_under_payload_root(
    command_parts: &mut [String],
    tool_spec: &UnifiedToolSpec,
    tool_call_id: &str,
    tools_dir: &Path,
) -> Result<(), ConductorError> {
    if tool_spec.payload_staging != PayloadStaging::InPlace {
        return Ok(());
    }
    let Some(first) = command_parts.first_mut() else {
        return Ok(());
    };
    if tool_spec.tool_content_map.is_empty() || Path::new(first.as_str()).is_absolute() {
        return Ok(());
    }
    let payload_root = crate::runtime_env::provisioned_payload_dir(tools_dir, tool_call_id);
    let executable = payload_root.join(&*first);
    if !executable.is_file() {
        return Err(ConductorError::Workflow(format!(
            "tool '{}' resolves its executable to '{}', which is not a file under its payload \
             directory '{}'",
            tool_call_id,
            executable.display(),
            payload_root.display(),
        )));
    }
    *first = executable.to_string_lossy().into_owned();
    Ok(())
}

/// Characters that may precede a path-shaped value inside one command part.
///
/// A part is not always a bare path. yt-dlp names a companion as a
/// `<runtime>:<path>` pair, a document may join a flag to its value with `=`,
/// and a comma-separated list of paths puts one after each comma, so a path may
/// begin after any of these rather than only at the start of the part.
const ARGUMENT_VALUE_SEPARATORS: [char; 3] = [':', '=', ','];

/// The characters a path is spelled with.
///
/// Both spellings name the same tree, and a content-map key always uses `/`, so
/// matching normalizes to that and leaves the parts of a value it does not
/// rewrite exactly as the document wrote them.
const PATH_SEPARATORS: [char; 2] = ['/', '\\'];

/// Resolves the payload paths a command names outside its executable.
///
/// A document names an inlined companion relative to the sandbox
/// (`deps/ffmpeg/linux/ffmpeg`, `deps/deno/linux/deno`) because the copy
/// strategy put that tree in the sandbox. `in_place` leaves the sandbox without
/// one, so every command part is rewritten to name the same entry under the
/// payload directory: otherwise a flag such as `--ffmpeg-location` would point at a
/// path that does not exist and the tool would fail on a payload the document
/// declared.
///
/// The rewrite is driven by the tool's own content map, so it can only reach a
/// path the payload actually holds. A directory key names a tree and covers
/// every path inside it (`deps/ffmpeg/linux/` covers
/// `deps/ffmpeg/linux/ffmpeg`); a file key covers itself. Nothing else is
/// rewritten: an output template a tool fills in later, a URL, and a plain flag
/// value name no content-map entry, so they keep the sandbox-relative spelling
/// the document gave them.
///
/// `hard_link` and `copy` leave the arguments alone, because both put the tree
/// in the sandbox under the names the document already used.
pub(super) fn pre_qualify_payload_arguments(
    command_parts: &mut [String],
    tool_spec: &UnifiedToolSpec,
    tool_call_id: &str,
    tools_dir: &Path,
) {
    if tool_spec.payload_staging != PayloadStaging::InPlace {
        return;
    }
    let prefixes = payload_argument_prefixes(tool_spec);
    if prefixes.is_empty() {
        return;
    }
    let payload_dir = crate::runtime_env::provisioned_payload_dir(tools_dir, tool_call_id);
    let root = payload_dir.to_string_lossy();
    let root = root.trim_end_matches(['/', '\\']);
    for part in command_parts.iter_mut().skip(1) {
        if let Some(qualified) = qualify_argument(part, root, &prefixes) {
            *part = qualified;
        }
    }
}

/// Every path a command argument may name that the payload holds, longest first.
///
/// Each hash-valued content-map key contributes itself and every directory above
/// it, so a value that names only the directory still resolves: `deps/ffmpeg`
/// and `deps/ffmpeg/linux` both name trees the payload holds when it holds
/// `deps/ffmpeg/linux/ffmpeg`.
///
/// Longest first is what makes such a value resolve to the deepest path that
/// matches rather than to an ancestor, and a value that does not parse as a hash
/// is an inline description rather than a payload entry, so it contributes
/// nothing — the same rule `require_usable_payload_root` applies.
fn payload_argument_prefixes(tool_spec: &UnifiedToolSpec) -> Vec<String> {
    let mut prefixes: BTreeSet<String> = BTreeSet::new();
    for (key, value) in &tool_spec.tool_content_map {
        if value.parse::<Hash>().is_err() {
            continue;
        }
        let trimmed = key.trim_end_matches(PATH_SEPARATORS);
        if trimmed.is_empty() || trimmed == "." {
            continue;
        }
        let mut end = trimmed.len();
        loop {
            prefixes.insert(trimmed[..end].to_string());
            match trimmed[..end].rfind('/') {
                Some(index) => end = index,
                None => break,
            }
        }
    }
    let mut prefixes: Vec<String> = prefixes.into_iter().collect();
    prefixes.sort_by(|left, right| right.len().cmp(&left.len()).then_with(|| left.cmp(right)));
    prefixes
}

/// Rewrites every content-map path one command part names, or answers `None`
/// when it names none.
fn qualify_argument(part: &str, payload_root: &str, prefixes: &[String]) -> Option<String> {
    // A backslash and a forward slash name the same tree and both occupy one
    // byte, so the normalized spelling can be matched and the part sliced at the
    // same offsets: only the matched path is rewritten, and every other byte of a
    // value the document wrote survives untouched.
    let normalized = part.replace('\\', "/");
    let mut qualified = String::with_capacity(part.len());
    let mut offset = 0;
    let mut rewrote = false;
    while offset < part.len() {
        let Some((index, prefix)) = first_payload_path(&normalized[offset..], prefixes) else {
            break;
        };
        let start = offset + index;
        qualified.push_str(&part[offset..start]);
        qualified.push_str(payload_root);
        qualified.push('/');
        qualified.push_str(prefix);
        rewrote = true;
        offset = start + prefix.len();
    }
    if rewrote {
        qualified.push_str(&part[offset..]);
    }
    rewrote.then_some(qualified)
}

/// Finds the first content-map path in `text`, answering where it starts and
/// what it spells.
///
/// A match begins at the start of the text or after one of
/// [`ARGUMENT_VALUE_SEPARATORS`], and a file key also has to end at the end of
/// the text or before a path separator. Without those boundaries a coincidental
/// substring of an unrelated value — a filename that happens to contain a key,
/// or a longer path the key only prefixes — would be rewritten.
fn first_payload_path<'a>(text: &str, prefixes: &'a [String]) -> Option<(usize, &'a String)> {
    for (index, _) in text.char_indices() {
        if index > 0 {
            let preceding = text[..index].chars().next_back()?;
            if !ARGUMENT_VALUE_SEPARATORS.contains(&preceding) {
                continue;
            }
            if starts_a_drive_relative_path(text, index) {
                continue;
            }
        }
        for prefix in prefixes {
            let Some(candidate) = text.get(index..index + prefix.len()) else {
                continue;
            };
            if candidate != prefix.as_str() {
                continue;
            }
            let trailing = &text[index + prefix.len()..];
            let ends_cleanly =
                trailing.is_empty() || trailing.starts_with('/') || trailing.starts_with(',');
            if ends_cleanly {
                return Some((index, prefix));
            }
        }
    }
    None
}

/// Whether the match at `index` follows a Windows drive letter rather than a
/// value separator.
///
/// `C:deps/ffmpeg/linux` names a path relative to the current directory of the
/// `C:` drive, so the `:` belongs to the path and resolving what follows it
/// against the payload root would turn the value into a different absolute path
/// than the document meant.
fn starts_a_drive_relative_path(text: &str, index: usize) -> bool {
    if index < 2 || !text[..index].ends_with(':') {
        return false;
    }
    let mut before = text[..index - 1].chars();
    let Some(letter) = before.next_back() else {
        return false;
    };
    if !letter.is_ascii_alphabetic() {
        return false;
    }
    match before.next_back() {
        None => true,
        Some(separator) => ARGUMENT_VALUE_SEPARATORS.contains(&separator),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use mediapm_cas::InMemoryCas;

    use super::*;

    /// Creates a small uncompressed ZIP with the given entries.
    fn make_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
        use std::io::Write;
        let cursor = std::io::Cursor::new(Vec::new());
        let mut writer = zip::ZipWriter::new(cursor);
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        for (name, content) in entries {
            writer.start_file(*name, opts).unwrap();
            writer.write_all(content).unwrap();
        }
        let cursor = writer.finish().unwrap();
        cursor.into_inner()
    }

    #[tokio::test]
    async fn materialize_dir_entry_unpacks_zip() {
        let cas = InMemoryCas::default();
        let zip_bytes = make_zip(&[("foo.txt", b"hello")]);
        let hash = cas.put(bytes::Bytes::from(zip_bytes.clone())).await.unwrap();

        let mut cmap = BTreeMap::new();
        cmap.insert("linux/".to_string(), hash.to_hex());

        let sandbox_dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let gate = Arc::new(DirGate::new());
        materialize_content_map(&cas, &cmap, sandbox_dir.path(), &gate).await.unwrap();

        let unpacked = sandbox_dir.path().join("linux/foo.txt");
        let content = std::fs::read(&unpacked).unwrap();
        assert_eq!(content, b"hello");
    }

    #[tokio::test]
    async fn materialize_file_entry_writes_verbatim() {
        let cas = InMemoryCas::default();
        let content = b"#!/bin/sh\necho hello\n";
        let hash = cas.put(bytes::Bytes::from(content.to_vec())).await.unwrap();

        let mut cmap = BTreeMap::new();
        cmap.insert("linux/sd".to_string(), hash.to_hex());

        let sandbox_dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let gate = Arc::new(DirGate::new());
        materialize_content_map(&cas, &cmap, sandbox_dir.path(), &gate).await.unwrap();

        let file_path = sandbox_dir.path().join("linux/sd");
        let written = std::fs::read(&file_path).unwrap();
        assert_eq!(written, content);
    }

    #[tokio::test]
    async fn materialize_mixed_entries() {
        let cas = InMemoryCas::default();

        // ZIP entry
        let zip_bytes = make_zip(&[("bin/tool", b"binary")]);
        let zip_hash = cas.put(bytes::Bytes::from(zip_bytes)).await.unwrap();

        // File entry
        let file_content = b"config=value\n";
        let file_hash = cas.put(bytes::Bytes::from(file_content.to_vec())).await.unwrap();

        let mut cmap = BTreeMap::new();
        cmap.insert("linux/".to_string(), zip_hash.to_hex());
        cmap.insert("./cfg".to_string(), file_hash.to_hex());

        let sandbox_dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let gate = Arc::new(DirGate::new());
        materialize_content_map(&cas, &cmap, sandbox_dir.path(), &gate).await.unwrap();

        // ZIP-unpacked file
        let tool_path = sandbox_dir.path().join("linux/bin/tool");
        assert!(tool_path.exists(), "ZIP-unpacked file should exist");
        assert_eq!(std::fs::read(&tool_path).unwrap(), b"binary");

        // Verbatim file
        let cfg_path = sandbox_dir.path().join("./cfg");
        assert!(cfg_path.exists(), "verbatim file should exist");
        assert_eq!(std::fs::read(&cfg_path).unwrap(), b"config=value\n");
    }

    #[tokio::test]
    async fn materialize_invalid_hash_skips_silently() {
        let cas = InMemoryCas::default();
        let mut cmap = BTreeMap::new();
        cmap.insert("linux/".to_string(), "not-a-hash".to_string());

        let sandbox_dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let gate = Arc::new(DirGate::new());
        materialize_content_map(&cas, &cmap, sandbox_dir.path(), &gate).await.unwrap();

        // No file should be created (the invalid hash is skipped).
        let path = sandbox_dir.path().join("linux/");
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn materialize_empty_zip_packs_nothing() {
        let cas = InMemoryCas::default();
        let zip_bytes = make_zip(&[]);
        let hash = cas.put(bytes::Bytes::from(zip_bytes)).await.unwrap();

        let mut cmap = BTreeMap::new();
        cmap.insert("linux/".to_string(), hash.to_hex());

        let sandbox_dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let gate = Arc::new(DirGate::new());
        materialize_content_map(&cas, &cmap, sandbox_dir.path(), &gate).await.unwrap();

        // The directory entry was created (empty).
        let dir = sandbox_dir.path().join("linux/");
        assert!(dir.is_dir());
        // No files inside.
        let mut entries = std::fs::read_dir(&dir).unwrap();
        assert!(entries.next().is_none());
    }

    #[tokio::test]
    async fn materialize_content_map_refuses_escaping_file_level_key() {
        let cas = InMemoryCas::default();
        let content = b"payload";
        let hash = cas.put(bytes::Bytes::from(content.to_vec())).await.expect("store content");

        let mut cmap = BTreeMap::new();
        cmap.insert("../escape".to_string(), hash.to_hex());

        let sandbox_dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let gate = Arc::new(DirGate::new());
        let err = materialize_content_map(&cas, &cmap, sandbox_dir.path(), &gate)
            .await
            .expect_err("escaping content map key must be refused");
        let msg = err.to_string();
        assert!(msg.contains("content map key '../escape'"), "key named in: {msg}");
        assert!(msg.contains("must not contain a '..' component"), "rule named in: {msg}");
    }

    /// A closed runtime gate must refuse sandbox creation, not create a tree.
    ///
    /// A facade that was shut down must not leave a `{tmp}/sandbox/<key>` tree
    /// behind after its owner removed the runtime tmp directory.
    #[tokio::test]
    async fn closed_gate_refuses_sandbox_creation() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let base_tmp_dir = dir.path().join("runtime");
        let gate = std::sync::Arc::new(mediapm_utils::dir_gate::DirGate::new());
        gate.close();

        let error = create_sandbox(&base_tmp_dir, &Hash::from_content(b"key"), &gate)
            .await
            .expect_err("a closed gate must refuse sandbox creation");
        assert!(matches!(error, ConductorError::Io { .. }), "unexpected error: {error}");
        assert!(error.to_string().contains("create sandbox directory"), "operation in: {error}");
        assert!(!base_tmp_dir.exists(), "a refused sandbox creation made a directory");
    }

    /// A closed runtime gate must refuse content-map parent creation.
    ///
    /// Writing a file-level content entry creates its parent under the step
    /// sandbox; that creation must be leased so a shut-down facade cannot
    /// resurrect the sandbox tree.
    #[tokio::test]
    async fn closed_gate_refuses_materialized_content_parent_creation() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let sandbox_dir = dir.path().join("sandbox");
        let cas = InMemoryCas::default();
        let hash = cas.put(bytes::Bytes::from(b"payload".to_vec())).await.expect("store content");
        let cmap = BTreeMap::from([("nested/tool".to_string(), hash.to_hex())]);
        let gate = std::sync::Arc::new(mediapm_utils::dir_gate::DirGate::new());
        gate.close();

        let error = materialize_content_map(&cas, &cmap, &sandbox_dir, &gate)
            .await
            .expect_err("a closed gate must refuse content materialization");
        assert!(matches!(error, ConductorError::Io { .. }), "unexpected error: {error}");
        assert!(
            error.to_string().contains("create content parent directory"),
            "operation in: {error}"
        );
        assert!(!sandbox_dir.exists(), "a refused materialization made a directory");
    }
}

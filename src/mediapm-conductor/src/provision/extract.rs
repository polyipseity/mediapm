//! CAS pre-fetch and synchronous extraction logic.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures_util::future::try_join_all;
use mediapm_cas::{CasApi, Hash};

use crate::error::ConductorError;

use super::helpers::{
    classify_content_map_key, ensure_payload_tree_user_execute_bits, ensure_user_execute_bit,
    now_unix_seconds, persist_cache_metadata, record_cache_hit,
};
use super::types::{ContentMapKeyKind, Metadata, ProvisionedTool};
use super::{LOCK_FILE_HEADER, VERSION};

/// Writes all cache entries (files and directories) into the payload directory.
fn write_cache_entries(
    payload_dir: &Path,
    entries_with_bytes: &[(String, ContentMapKeyKind, Vec<u8>)],
) -> Result<(), ConductorError> {
    for (key, kind, bytes) in entries_with_bytes {
        match kind {
            ContentMapKeyKind::File { relative_path } => {
                let target_path = payload_dir.join(relative_path);
                if let Some(parent) = target_path.parent() {
                    fs::create_dir_all(parent).map_err(|source| ConductorError::Io {
                        operation: "creating tool-content file parent directories".to_string(),
                        path: parent.to_path_buf(),
                        source,
                    })?;
                }
                fs::write(&target_path, bytes).map_err(|source| ConductorError::Io {
                    operation: "writing tool-content file to cache payload".to_string(),
                    path: target_path.clone(),
                    source,
                })?;
                ensure_user_execute_bit(&target_path)?;
            }
            ContentMapKeyKind::Directory { relative_dir } => {
                let unpack_dir = if relative_dir.as_os_str().is_empty() {
                    payload_dir.to_path_buf()
                } else {
                    payload_dir.join(relative_dir)
                };
                mediapm_conductor_builtin_archive::unpack_zip_bytes_to_directory(
                    bytes,
                    &unpack_dir,
                )
                .map_err(|err| {
                    ConductorError::Workflow(format!(
                        "tool content map directory key '{key}' expects ZIP payload, \
                         but unpack failed: {err}"
                    ))
                })?;
            }
        }
    }
    Ok(())
}

/// Fetches all bytes referenced by `content_map` from the CAS concurrently.
pub(crate) async fn fetch_all_cas_entries<C: CasApi + Send + Sync + 'static>(
    cas: Arc<C>,
    content_map: &BTreeMap<String, Hash>,
) -> Result<Vec<(String, ContentMapKeyKind, Vec<u8>)>, ConductorError> {
    let classified: Vec<(String, Hash, ContentMapKeyKind)> = content_map
        .iter()
        .map(|(key, hash)| {
            let kind = classify_content_map_key(key)?;
            Ok::<_, ConductorError>((key.clone(), *hash, kind))
        })
        .collect::<Result<Vec<_>, _>>()?;

    try_join_all(classified.into_iter().map(|(key, hash, kind)| {
        let cas = Arc::clone(&cas);
        async move {
            let bytes = cas.get(hash).await.map_err(ConductorError::Cas)?;
            Ok::<_, ConductorError>((key, kind, bytes.to_vec()))
        }
    }))
    .await
}

/// Groups the four paths that describe one tool-content cache entry.
pub(crate) struct ExtractPaths {
    pub entry_dir: PathBuf,
    pub lock_path: PathBuf,
    pub payload_dir: PathBuf,
    pub metadata_path: PathBuf,
}

/// Validates content-map entries do not collide on the same target path.
fn build_collision_map(
    entries_with_bytes: &[(String, ContentMapKeyKind, Vec<u8>)],
) -> Result<(), ConductorError> {
    let mut claimed: BTreeMap<PathBuf, String> = BTreeMap::new();
    for (key, kind, bytes) in entries_with_bytes {
        match kind {
            ContentMapKeyKind::File { relative_path } => {
                if let Some(prev) = claimed.insert(relative_path.clone(), key.clone()) {
                    return Err(ConductorError::Workflow(format!(
                        "tool content map entries '{prev}' and '{key}' both materialize \
                         '{}' and would overwrite each other",
                        relative_path.display()
                    )));
                }
            }
            ContentMapKeyKind::Directory { relative_dir } => {
                let members = mediapm_conductor_builtin_archive::list_zip_member_file_paths(bytes)
                    .map_err(|err| {
                        ConductorError::Workflow(format!(
                            "tool content map directory key '{key}' expects ZIP payload, \
                             but member listing failed: {err}"
                        ))
                    })?;
                for member in members {
                    let full_path = if relative_dir.as_os_str().is_empty() {
                        PathBuf::from(&member)
                    } else {
                        relative_dir.join(&member)
                    };
                    if let Some(prev) = claimed.insert(full_path.clone(), key.clone()) {
                        return Err(ConductorError::Workflow(format!(
                            "tool content map entries '{prev}' and '{key}' both materialize \
                             '{}' and would overwrite each other",
                            full_path.display()
                        )));
                    }
                }
            }
        }
    }
    Ok(())
}

/// Synchronous extraction: acquires exclusive lock, extracts payloads, writes
/// metadata, then downgrades to a shared lock.
pub(crate) fn extract_sync(
    paths: &ExtractPaths,
    content_map: &BTreeMap<String, Hash>,
    entries_with_bytes: &[(String, ContentMapKeyKind, Vec<u8>)],
    metadata_schema_file: Option<&Path>,
) -> Result<ProvisionedTool, ConductorError> {
    // Ensure the entry directory exists before opening the lock file.
    fs::create_dir_all(&paths.entry_dir).map_err(|source| ConductorError::Io {
        operation: "creating tool-content cache entry directory".to_string(),
        path: paths.entry_dir.clone(),
        source,
    })?;

    // Open/create the lock file and acquire an exclusive (write) lock.
    // This blocks until any other worker's extraction finishes.
    let excl_file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&paths.lock_path)
        .map_err(|source| ConductorError::Io {
            operation: "opening tool-content cache lock file".to_string(),
            path: paths.lock_path.clone(),
            source,
        })?;
    excl_file.lock().map_err(|source| ConductorError::Io {
        operation: "acquiring exclusive lock on tool-content cache entry".to_string(),
        path: paths.lock_path.clone(),
        source,
    })?;

    // Double-check: another process may have populated the entry while we
    // were waiting for the exclusive lock.
    if let Some(guard) = double_check_hit(
        &paths.payload_dir,
        &paths.metadata_path,
        &paths.lock_path,
        &excl_file,
        content_map,
        metadata_schema_file,
    )? {
        drop(excl_file);
        return Ok(guard);
    }

    // --- Cache miss: validate and extract ---
    build_collision_map(entries_with_bytes)?;

    // Phase 2: remove stale entry, create fresh payload dir, extract.
    if paths.entry_dir.exists() {
        fs::remove_dir_all(&paths.entry_dir).map_err(|source| ConductorError::Io {
            operation: "removing stale tool-content cache entry".to_string(),
            path: paths.entry_dir.clone(),
            source,
        })?;
    }
    fs::create_dir_all(&paths.payload_dir).map_err(|source| ConductorError::Io {
        operation: "creating tool-content cache payload directory".to_string(),
        path: paths.payload_dir.clone(),
        source,
    })?;

    write_cache_entries(&paths.payload_dir, entries_with_bytes)?;
    ensure_payload_tree_user_execute_bits(&paths.payload_dir)?;

    // Phase 3: recreate the lock file (removed by remove_dir_all above) with
    // its header, then persist metadata atomically.
    write_lock_header(&paths.lock_path)?;

    let schema = metadata_schema_file.map(|schema_file| {
        mediapm_utils::path::relative_json_ref(&paths.metadata_path, schema_file)
    });
    persist_cache_metadata(
        &paths.metadata_path,
        &Metadata {
            schema,
            version: VERSION,
            content_map: content_map.clone(),
            // Read where the entry is published: an extraction that waited on
            // the lock has just finished writing, and the time it was queued is
            // not when the payload became usable.
            last_used_unix_seconds: now_unix_seconds(),
        },
    )?;

    // Acquire a shared lock on the new lock file while still holding the
    // exclusive lock on the old inode (orphaned by remove_dir_all). The open
    // does not truncate: the header written above is what a reader of the file
    // finds, and emptying it here would leave the file blank instead.
    let shared_lock = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&paths.lock_path)
        .map_err(|source| ConductorError::Io {
            operation: "opening new tool-content cache lock file for shared lock".to_string(),
            path: paths.lock_path.clone(),
            source,
        })?;
    shared_lock.lock_shared().map_err(|source| ConductorError::Io {
        operation: "acquiring shared lock on new tool-content cache entry".to_string(),
        path: paths.lock_path.clone(),
        source,
    })?;

    // Drop the exclusive lock fd — the old inode is now orphaned and the new
    // lock file holds the shared lock via shared_lock.
    drop(excl_file);

    Ok(ProvisionedTool { payload_dir: paths.payload_dir.clone(), _lock_file: shared_lock })
}

/// Creates the entry's lock file and writes its header.
///
/// The caller reaches this only after `remove_dir_all` of the entry directory,
/// so the file is new: there is no earlier text here to preserve, and the header
/// is the whole of what this file ever holds. The exclusive lock the caller holds
/// is on the inode that removal orphaned, not on this one — this file is created
/// unlocked and the caller takes its shared lock on it a few lines later — so the
/// write is safe because the file is new, not because it is locked.
fn write_lock_header(lock_path: &Path) -> Result<(), ConductorError> {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(true)
        .open(lock_path)
        .map_err(|source| ConductorError::Io {
            operation: "recreating tool-content cache lock file after extraction".to_string(),
            path: lock_path.to_path_buf(),
            source,
        })?;
    file.write_all(LOCK_FILE_HEADER.as_bytes()).map_err(|source| ConductorError::Io {
        operation: "writing the tool-content cache lock header".to_string(),
        path: lock_path.to_path_buf(),
        source,
    })
}

/// Checks whether another process completed extraction while we waited for
/// the exclusive lock.
fn double_check_hit(
    payload_dir: &Path,
    metadata_path: &Path,
    lock_path: &Path,
    excl_file: &std::fs::File,
    content_map: &BTreeMap<String, Hash>,
    metadata_schema_file: Option<&Path>,
) -> Result<Option<ProvisionedTool>, ConductorError> {
    if !payload_dir.is_dir() {
        return Ok(None);
    }
    let Ok(raw) = fs::read_to_string(metadata_path) else {
        return Ok(None);
    };
    let Ok(metadata) = serde_json::from_str::<Metadata>(&raw) else {
        return Ok(None);
    };
    if metadata.version != VERSION || metadata.content_map != *content_map {
        return Ok(None);
    }

    // Double-check hit — another worker finished extraction while we waited.
    record_cache_hit(metadata_path, content_map, metadata_schema_file);
    // Clone fd and downgrade to shared.
    let shared_file = excl_file.try_clone().map_err(|source| ConductorError::Io {
        operation: "duplicating lock fd for shared downgrade".to_string(),
        path: lock_path.to_path_buf(),
        source,
    })?;
    shared_file.lock_shared().map_err(|source| ConductorError::Io {
        operation: "downgrading exclusive lock to shared after double-check hit".to_string(),
        path: lock_path.to_path_buf(),
        source,
    })?;
    Ok(Some(ProvisionedTool { payload_dir: payload_dir.to_path_buf(), _lock_file: shared_file }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A second extraction of an entry another call already completed is a hit.
    ///
    /// The double-check exists because the exclusive lock can be won by a caller
    /// whose entry was populated while it waited. Nothing tested it, and the path
    /// is reachable without a race: `extract_sync` is crate-visible, so a second
    /// call with matching metadata arrives at it directly. The sentinel is what
    /// tells a hit from a miss — a miss removes the entry directory, so a file
    /// planted there survives only if nothing re-extracted.
    #[test]
    fn a_second_extraction_of_a_completed_entry_is_a_hit() {
        let root = mediapm_utils::temp::output_dir().expect("artifact dir");
        let entry_dir = root.path().join("entry");
        let paths = ExtractPaths {
            entry_dir: entry_dir.clone(),
            lock_path: entry_dir.join("lock"),
            payload_dir: entry_dir.join("payload"),
            metadata_path: entry_dir.join("metadata.json"),
        };
        let content_map =
            BTreeMap::from([("payload/tool".to_string(), Hash::from_content(b"payload bytes"))]);
        let entries = vec![(
            "payload/tool".to_string(),
            ContentMapKeyKind::File { relative_path: PathBuf::from("tool") },
            b"payload bytes".to_vec(),
        )];

        let first = extract_sync(&paths, &content_map, &entries, None).expect("first extraction");
        let payload_dir = first.payload_dir.clone();
        assert!(payload_dir.join("tool").is_file(), "the first call writes the payload");
        // The guard holds a shared lock on the entry, and the second call asks for
        // the exclusive one, so a guard still alive here would wait for itself.
        drop(first);

        let sentinel = payload_dir.join("sentinel");
        fs::write(&sentinel, b"still here").expect("plant the sentinel");

        let second = extract_sync(&paths, &content_map, &entries, None).expect("second extraction");

        assert!(
            sentinel.is_file(),
            "a completed entry is served as it stands, so nothing removed the sentinel",
        );
        assert!(second.payload_dir.join("tool").is_file(), "the hit still serves the payload");
        assert_eq!(second.payload_dir, payload_dir, "the hit names the entry it found");
        let metadata = fs::read_to_string(&paths.metadata_path).expect("read metadata");
        let decoded: Metadata = serde_json::from_str(&metadata).expect("parse metadata");
        assert_eq!(decoded.content_map, content_map, "the hit records the content map it served");
    }

    #[test]
    fn extraction_writes_relative_metadata_schema_ref_and_read_ignores_unknown_schema() {
        let root = mediapm_utils::temp::output_dir().expect("artifact dir");
        let entry_dir = root.path().join("entry");
        let schema_file = root
            .path()
            .join("schemas")
            .join("custom")
            .join("provisioned-tool-metadata")
            .join("v2.schema.json");
        fs::create_dir_all(schema_file.parent().expect("schema parent"))
            .expect("create schema dir");
        fs::write(&schema_file, b"{}\n").expect("write schema");

        let paths = ExtractPaths {
            entry_dir: entry_dir.clone(),
            lock_path: entry_dir.join("lock"),
            payload_dir: entry_dir.join("payload"),
            metadata_path: entry_dir.join("metadata.json"),
        };
        let content_map =
            BTreeMap::from([("payload/tool".to_string(), Hash::from_content(b"payload bytes"))]);
        let entries = vec![(
            "payload/tool".to_string(),
            ContentMapKeyKind::File { relative_path: PathBuf::from("tool") },
            b"payload bytes".to_vec(),
        )];

        let _guard = extract_sync(&paths, &content_map, &entries, Some(schema_file.as_path()))
            .expect("extraction with schema");

        let metadata = fs::read_to_string(&paths.metadata_path).expect("read metadata");
        let value: serde_json::Value =
            serde_json::from_str(&metadata).expect("parse metadata json");
        let schema_ref = value["$schema"].as_str().expect("$schema string");
        assert!(
            !std::path::Path::new(schema_ref).is_absolute(),
            "schema ref must be relative: {schema_ref}"
        );
        let resolved = paths.metadata_path.parent().expect("metadata parent").join(schema_ref);
        assert_eq!(
            fs::canonicalize(&resolved).expect("canonical resolved"),
            fs::canonicalize(&schema_file).expect("canonical schema"),
            "schema ref must resolve to the provided schema file"
        );

        // Unknown $schema values are accepted and payload fields remain strict.
        let mut mutated = value.clone();
        mutated["$schema"] = serde_json::Value::String("unknown/location.json".to_owned());
        let decoded: Metadata = serde_json::from_value(mutated).expect("unknown $schema accepted");
        assert_eq!(decoded.content_map, content_map);

        let mut bad = value;
        bad["unexpected"] = serde_json::Value::Bool(true);
        // Metadata has no deny_unknown_fields today; payload fields are still strict by type.
        let decoded: Metadata = serde_json::from_value(bad).expect("unknown extra field tolerated");
        assert_eq!(decoded.content_map, content_map);
    }
}

//! Conductor-owned export of config contracts and JSON schemas.
//!
//! Conductor is the single exporter for conductor-owned and CAS-owned schemas.
//! CAS remains the semantic owner of its metadata format and schema definitions;
//! conductor exports those schemas because it is the closest config-bearing layer.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use crate::error::ConductorError;

/// Exports the conductor schema/contract tree into `output`.
///
/// Writes embedded Nickel contract sources (internal keys `config/mod.ncl` and
/// `config/v1.ncl` ... `config/vN.ncl`, exported as `conductor-config/mod.ncl` and
/// `conductor-config/vN.ncl`) and JSON Schemas (2020-12, via schemars) for
/// conductor-owned and CAS-owned data files:
/// - `conductor-state` (conductor orchestration state)
/// - `cas-metadata`, `cas-maintenance` (semantic owner: mediapm-cas)
/// - `conductor-maintenance` (conductor maintenance cursor)
/// - `provisioned-tool-metadata` (provisioned tool metadata)
/// - `step-output-manifest` (step-output run manifest)
///
/// User-cache schemas (`user-cache-tools`, `user-cache-tool-metadata`) are
/// mediapm-owned and exported by `mediapm::export_config_contracts`.
///
/// Every exported text file carries the shared generated-file banner. Files
/// whose bytes are already identical are left untouched. Stale generated files
/// in known-owned locations are removed; unknown files are preserved.
///
/// # Errors
///
/// Returns [`ConductorError::Io`] when the output directory cannot be created
/// or a file cannot be written.
pub fn export_config_contracts(output: &Path) -> Result<(), ConductorError> {
    std::fs::create_dir_all(output).map_err(|source| ConductorError::Io {
        operation: "creating schema export directory".to_string(),
        path: output.to_path_buf(),
        source,
    })?;

    write_contract_schema_tree(output)?;
    export_json_schemas(output)?;
    Ok(())
}

fn write_contract_schema_tree(output: &Path) -> Result<(), ConductorError> {
    let mut written: BTreeSet<PathBuf> = BTreeSet::new();
    for (filename, source) in crate::config::versions::contract_sources() {
        let dest_name = filename.replacen("config/", "conductor-config/", 1);
        let dest = output.join(&dest_name);
        write_contract_file(&dest, source)?;
        written.insert(dest);
    }
    prune_stale_top_level_schema_files(output, &written)?;
    prune_stale_generated_schema_dirs(output)?;
    // Old `config/` dir held contract NCL files before the conductor-config/ rename.
    prune_stale_generated_schema_dir(&output.join("config"))?;
    Ok(())
}

fn write_contract_file(path: &Path, source: &str) -> Result<(), ConductorError> {
    let bytes = mediapm_utils::generated::prepend_banner(source.as_bytes());
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|source_err| ConductorError::Io {
            operation: "creating schema export directory".to_string(),
            path: parent.to_path_buf(),
            source: source_err,
        })?;
    }
    if std::fs::read(path).is_ok_and(|existing| existing == bytes) {
        return Ok(());
    }
    mediapm_utils::fs::write_bytes_atomically(path, &bytes).map_err(|source_err| {
        ConductorError::Io {
            operation: "writing schema file".to_string(),
            path: path.to_path_buf(),
            source: source_err,
        }
    })
}

fn is_generated_ncl_schema_name(name: &str) -> bool {
    if name == "mod.ncl" {
        return true;
    }
    let has_ncl_ext =
        std::path::Path::new(name).extension().is_some_and(|ext| ext.eq_ignore_ascii_case("ncl"));
    name.starts_with('v')
        && has_ncl_ext
        && name.len() > "v.ncl".len()
        && name[1..name.len() - 4].chars().all(|ch| ch.is_ascii_digit())
}

fn remove_stale_schema_file(path: &Path) -> Result<(), ConductorError> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(ConductorError::Io {
                operation: "removing stale schema export file".to_string(),
                path: path.to_path_buf(),
                source,
            });
        }
    }
    Ok(())
}

fn prune_empty_schema_dir(path: &Path) -> Result<(), ConductorError> {
    match std::fs::remove_dir(path) {
        Ok(()) => {}
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                || error.kind() == std::io::ErrorKind::DirectoryNotEmpty => {}
        Err(source) => {
            return Err(ConductorError::Io {
                operation: "removing stale schema export dir".to_string(),
                path: path.to_path_buf(),
                source,
            });
        }
    }
    Ok(())
}

fn prune_stale_top_level_schema_files(
    output: &Path,
    written: &BTreeSet<PathBuf>,
) -> Result<(), ConductorError> {
    for entry in std::fs::read_dir(output).map_err(|source| ConductorError::Io {
        operation: "reading schema export directory".to_string(),
        path: output.to_path_buf(),
        source,
    })? {
        let entry = entry.map_err(|source| ConductorError::Io {
            operation: "reading schema export directory entry".to_string(),
            path: output.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        if written.contains(&path) {
            continue;
        }
        let file_type = entry.file_type().map_err(|source| ConductorError::Io {
            operation: "reading schema export directory entry type".to_string(),
            path: path.clone(),
            source,
        })?;
        if !file_type.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if is_generated_ncl_schema_name(name) {
            remove_stale_schema_file(&path)?;
        }
    }
    Ok(())
}

fn prune_stale_generated_schema_dir(dir: &Path) -> Result<(), ConductorError> {
    match std::fs::read_dir(dir) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry.map_err(|source| ConductorError::Io {
                    operation: "reading stale schema export directory entry".to_string(),
                    path: dir.to_path_buf(),
                    source,
                })?;
                let path = entry.path();
                let file_type = entry.file_type().map_err(|source| ConductorError::Io {
                    operation: "reading stale schema export directory entry type".to_string(),
                    path: path.clone(),
                    source,
                })?;
                if !file_type.is_file() {
                    continue;
                }
                let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if is_generated_ncl_schema_name(name) {
                    remove_stale_schema_file(&path)?;
                }
            }
            prune_empty_schema_dir(dir)?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(ConductorError::Io {
                operation: "reading stale schema export directory".to_string(),
                path: dir.to_path_buf(),
                source,
            });
        }
    }
    Ok(())
}

fn prune_stale_generated_schema_dirs(output: &Path) -> Result<(), ConductorError> {
    for old_dir_name in [
        "versions",
        "shared",
        "document",
        "runtime",
        "hierarchy",
        "auth",
        "media",
        "tools",
        "workflows",
    ] {
        prune_stale_generated_schema_dir(&output.join(old_dir_name))?;
    }
    Ok(())
}

fn export_json_schemas(output: &Path) -> Result<(), ConductorError> {
    let mut files: Vec<(PathBuf, serde_json::Value)> = Vec::new();
    for (version, schema) in crate::state::versions::json_schema_values() {
        files
            .push((output.join("conductor-state").join(format!("v{version}.schema.json")), schema));
    }
    for (version, schema) in
        mediapm_cas::storage::metadata_store::metadata_snapshot_json_schema_values()
    {
        files.push((output.join("cas-metadata").join(format!("v{version}.schema.json")), schema));
    }
    for (version, schema) in mediapm_cas::storage::maintenance::json_schema_values() {
        files
            .push((output.join("cas-maintenance").join(format!("v{version}.schema.json")), schema));
    }
    for (version, schema) in crate::maintenance::json_schema_values() {
        files.push((
            output.join("conductor-maintenance").join(format!("v{version}.schema.json")),
            schema,
        ));
    }
    for (version, schema) in crate::provision::types::json_schema_values() {
        files.push((
            output.join("provisioned-tool-metadata").join(format!("v{version}.schema.json")),
            schema,
        ));
    }
    files.push((
        output.join("step-output-manifest").join("v1.schema.json"),
        crate::outputs::step_output_manifest_json_schema_value(),
    ));
    for (path, value) in &files {
        write_json_schema_file(path, value)?;
    }
    remove_stale_json_schema_paths(output, &files)?;
    Ok(())
}

fn is_generated_json_schema_name(name: &str) -> bool {
    name.starts_with('v')
        && name.ends_with(".schema.json")
        && name[1..name.len() - ".schema.json".len()].chars().all(|ch| ch.is_ascii_digit())
        && name.len() > "v.schema.json".len()
}

fn write_json_schema_file(path: &Path, value: &serde_json::Value) -> Result<(), ConductorError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|source| ConductorError::Io {
            operation: "creating json schema export dir".to_string(),
            path: parent.to_path_buf(),
            source,
        })?;
    }
    let mut bytes = serde_json::to_vec_pretty(value).map_err(|error| {
        ConductorError::Internal(format!("failed to encode JSON schema: {error}"))
    })?;
    bytes.push(b'\n');
    if std::fs::read(path).is_ok_and(|existing| existing == bytes) {
        return Ok(());
    }
    mediapm_utils::fs::write_bytes_atomically(path, &bytes).map_err(|source| ConductorError::Io {
        operation: "writing json schema".to_string(),
        path: path.to_path_buf(),
        source,
    })
}

fn remove_stale_schema_json_file(path: &Path) -> Result<(), ConductorError> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(ConductorError::Io {
            operation: "removing stale json schema".to_string(),
            path: path.to_path_buf(),
            source,
        }),
    }
}

fn remove_stale_generated_json_schema_files_in_dir(
    dir: &Path,
    written: &BTreeSet<PathBuf>,
) -> Result<(), ConductorError> {
    match std::fs::read_dir(dir) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry.map_err(|source| ConductorError::Io {
                    operation: "reading stale json schema dir".to_string(),
                    path: dir.to_path_buf(),
                    source,
                })?;
                let path = entry.path();
                let file_name = entry.file_name();
                let Some(name) = file_name.to_str() else {
                    continue;
                };
                if is_generated_json_schema_name(name) && !written.contains(&path) {
                    remove_stale_schema_json_file(&path)?;
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(ConductorError::Io {
                operation: "reading stale json schema dir".to_string(),
                path: dir.to_path_buf(),
                source,
            });
        }
    }
    Ok(())
}

fn cleanup_nested_schema_dir(
    parent: &Path,
    name: &str,
    written: &BTreeSet<PathBuf>,
) -> Result<(), ConductorError> {
    let nested = parent.join(name);
    remove_stale_generated_json_schema_files_in_dir(&nested, written)?;
    prune_empty_schema_dir(&nested)?;
    Ok(())
}

fn remove_stale_json_schema_paths(
    dir: &Path,
    written_files: &[(PathBuf, serde_json::Value)],
) -> Result<(), ConductorError> {
    let written: BTreeSet<PathBuf> = written_files.iter().map(|(p, _)| p.clone()).collect();
    // Old nested layout: cas/metadata/vN.schema.json.
    cleanup_nested_schema_dir(&dir.join("cas"), "metadata", &written)?;
    prune_empty_schema_dir(&dir.join("cas"))?;
    // Obsolete/stale conductor-owned generated schema dirs.
    for type_dir in [
        "maintenance-cursor",
        "maintenance",
        "step-outputs",
        "tools-index",
        "tool-metadata-index",
        "state",
    ] {
        remove_stale_generated_json_schema_files_in_dir(&dir.join(type_dir), &written)?;
        prune_empty_schema_dir(&dir.join(type_dir))?;
    }
    for type_dir in [
        "conductor-state",
        "cas-metadata",
        "cas-maintenance",
        "conductor-maintenance",
        "provisioned-tool-metadata",
        "step-output-manifest",
    ] {
        remove_stale_generated_json_schema_files_in_dir(&dir.join(type_dir), &written)?;
    }
    Ok(())
}

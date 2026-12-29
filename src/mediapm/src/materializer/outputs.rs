//! Remembering which managed outputs a run already proved.
//!
//! A managed output that shares no inode with its CAS object can only be checked
//! by reading it. A reflink and a copy are separate inodes by construction, and
//! so is every folder member and playlist body, because those are written from
//! bytes the run resolved rather than from a store object. Reading a library of
//! them to answer a question that has not changed is the cost this cache
//! removes.
//!
//! # What one record holds
//!
//! The hierarchy-relative path of an output, the hash its bytes were verified
//! against, how many bytes long it was, and its modification time read after
//! the read finished. A later run compares those four numbers against one stat
//! and reuses the record when they all agree.
//!
//! Reading the modification time after the read rather than before is what makes
//! the four numbers describe one state. A file replaced while it was being read
//! would otherwise produce a stamp pairing the new modification time with the
//! old bytes, and the next run would trust it.
//!
//! Four matching numbers are not proof of content. They are evidence, and the
//! evidence is a modification time: strong enough to skip a re-read, weak
//! enough that what it cannot see is written down below. The one case it cannot
//! see is a file that was edited and then given its old modification time back.
//!
//!
//! # What invalidates a record
//!
//! Any disagreement between those numbers and what the file shows now, plus a
//! file the platform will not stamp at all. A rewrite moves the length and the
//! modification time. An edit that keeps the length moves the modification
//! time. A document that resolves a different hash is compared against a
//! different hash and never matches. A file whose modification time the
//! platform will not report is never stamped, so it is read on every run, which
//! is the behaviour without this cache.
//!
//! One case survives, and it is the price of trusting a modification time: a
//! file rewritten and then handed its old modification time back keeps a record
//! that has stopped being true. Moving a timestamp backwards is deliberate work
//! that mediapm does not do, and nothing else in the tree does either.
//!
//! # What a stale cache costs
//!
//! One full read of one output, and nothing else. A cache that is missing,
//! unreadable, empty or written by a version this build does not know is read as
//! no records at all, which is the state a fresh workspace starts in. No run
//! fails over it and nothing in `state.json` depends on it.
//!
//! # Where it lives
//!
//! `<runtime>/cache/mediapm/materialization.json`, beside the workspace
//! metadata cache, and named for what it holds: the records of what this
//! workspace's materialization already proved. It is a cache, so a person is
//! free to delete it.
//!
//! The file names its format version and holds its records under `outputs`. A
//! file naming no version, naming one this build does not read, or failing to
//! parse is read as holding nothing, which is the state a fresh workspace
//! starts in; nothing about it is migrated.

use std::collections::BTreeMap;
use std::fs::Metadata;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::UNIX_EPOCH;

use mediapm_cas::Hash;
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::error::MediaPmError;
use crate::paths::MediaPmPaths;

/// Format version this build reads and writes.
///
/// A file carrying any other version is treated as carrying no records. That
/// costs one read per output, which is what a missing cache costs, and it keeps
/// numbers another build wrote from being read as these ones.
const CACHE_VERSION: u32 = 2;

/// One output the materializer verified, and the four numbers that proved it.
///
/// Public only so the tests can build and corrupt one by hand; the production
/// call sites read and write it through [`OutputCache`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub(super) struct OutputRecord {
    /// Hash the output's bytes were verified against, spelled the way the run
    /// spells it. A record naming any other hash describes a different file
    /// and is never matched against this one.
    pub(super) hash: String,
    /// Length the output had when it was verified, which settles the common
    /// case of something having replaced it in one stat.
    pub(super) len: u64,
    /// Modification time in nanoseconds since the unix epoch.
    pub(super) mtime_nanos: u64,
    /// Provenance of a record the zip-member path wrote: the pack hash and the
    /// member name, joined as `"{pack_hash}:{member}"`.
    ///
    /// Absent for every other output, and for records an older build wrote.
    /// It is what lets a later run prove a zip-member target unchanged without
    /// reading and inflating the pack again: the same pack and member name
    /// cannot yield different member bytes, so the recorded hash still
    /// describes them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) zip_member_source: Option<String>,
}

/// The cache file as it sits on disk.
///
/// Unknown fields are ignored rather than rejected. This is a cache rather than
/// a boundary type, and a field a future version adds must not turn a whole
/// file into a parse error, which would cost the same re-read a missing cache
/// costs but for no reason.
///
/// Visible to the crate so a test can corrupt one by hand. A cache whose
/// numbers are only ever written by the code that reads them is never tested
/// against a number somebody else put there, which is the only kind of number
/// a corrupt cache actually holds.
#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[schemars(
    title = "mediapm materialization cache v2",
    description = "Mediapm materialization output cache (version 2). Generated schema; this cache is machine-managed."
)]
pub(super) struct CacheFile {
    /// JSON Schema reference (relative path). Accepted and emitted by mediapm.
    #[serde(default, rename = "$schema", skip_serializing_if = "Option::is_none")]
    #[schemars(rename = "$schema")]
    pub(super) schema: Option<String>,
    /// Format version the file was written with.
    ///
    /// Required rather than defaulted: a file that names no version carries
    /// nothing this build can read, and a default would adopt it instead.
    pub(super) version: u32,
    /// Records by hierarchy-relative path, defaulted so a file carrying only a
    /// version reads as carrying none.
    #[serde(default)]
    pub(super) outputs: BTreeMap<String, OutputRecord>,
}

/// Historical v1 output record: no `zip_member_source`.
///
/// Schema-only. The v1 reader is intentionally absent; version-1 files are
/// warned-and-ignored on read (see `CACHE_VERSION` and `read_file`).
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
struct OutputRecordV1Schema {
    /// Hash the output's bytes were verified against.
    hash: String,
    /// Length the output had when it was verified.
    len: u64,
    /// Modification time in nanoseconds since the unix epoch.
    mtime_nanos: u64,
}

/// Historical v1 materialization cache envelope.
///
/// Schema-only. Version-1 files were warned-and-ignored on read; no reader
/// exists.
#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[schemars(
    title = "mediapm materialization cache v1",
    description = "Mediapm materialization output cache (version 1, historical). Generated schema; this cache is machine-managed."
)]
struct CacheFileV1Schema {
    /// Format version the file was written with (1).
    version: u32,
    /// Records by hierarchy-relative path.
    #[serde(default)]
    outputs: BTreeMap<String, OutputRecordV1Schema>,
}

/// Name of the file this build reads and writes.
const CACHE_FILE_NAME: &str = "materialization.json";

/// Where the records for this workspace are kept.
pub(super) fn cache_file_path(paths: &MediaPmPaths) -> PathBuf {
    paths.workspace_mediapm_cache_dir().join(CACHE_FILE_NAME)
}

fn cache_v1_json_schema_value() -> serde_json::Value {
    let mut value = serde_json::to_value(schemars::schema_for!(CacheFileV1Schema))
        .expect("materialization cache v1 schema serializes");
    if let Some(object) = value.as_object_mut() {
        object.insert(
            "title".to_owned(),
            serde_json::Value::String("mediapm materialization cache v1".to_owned()),
        );
        object.insert(
            "description".to_owned(),
            serde_json::Value::String(
                "Mediapm materialization output cache (version 1, historical). Generated schema; this cache is machine-managed."
                    .to_owned(),
            ),
        );
        // Pin the version property to the historical constant so the schema
        // describes the v1 envelope, not "any u32".
        if let Some(properties) = object.get_mut("properties").and_then(|v| v.as_object_mut()) {
            properties.insert(
                "version".to_owned(),
                serde_json::json!({
                    "type": "integer",
                    "const": 1,
                    "format": "uint32",
                    "minimum": 0,
                    "description": "Format version the file was written with (1)."
                }),
            );
        }
    }
    value
}

fn cache_v2_json_schema_value() -> serde_json::Value {
    let mut value = serde_json::to_value(schemars::schema_for!(CacheFile))
        .expect("materialization cache schema serializes");
    if let Some(object) = value.as_object_mut() {
        object.insert(
            "title".to_owned(),
            serde_json::Value::String("mediapm materialization cache v2".to_owned()),
        );
        object.insert(
            "description".to_owned(),
            serde_json::Value::String(
                "Mediapm materialization output cache (version 2). Generated schema; this cache is machine-managed."
                    .to_owned(),
            ),
        );
        if let Some(properties) = object.get_mut("properties").and_then(|v| v.as_object_mut()) {
            properties.insert(
                "version".to_owned(),
                serde_json::json!({
                    "type": "integer",
                    "const": 2,
                    "format": "uint32",
                    "minimum": 0,
                    "description": "Format version the file was written with."
                }),
            );
        }
    }
    value
}

/// Returns JSON Schemas for every readable materialization cache version.
///
/// Version 1 is historical (warn-and-ignored on read; no reader). Version 2 is
/// the current format.
pub(crate) fn json_schema_values() -> Vec<(u32, serde_json::Value)> {
    vec![(1, cache_v1_json_schema_value()), (2, cache_v2_json_schema_value())]
}

/// The file's modification time as whole nanoseconds since the unix epoch.
///
/// `None` when the platform declines to report it, or when the value falls
/// outside the range a `u64` of nanoseconds covers. Both answers mean the same
/// thing: this file cannot be stamped, so its check reads it.
pub(super) fn mtime_nanos(metadata: &Metadata) -> Option<u64> {
    let modified = metadata.modified().ok()?;
    let since_epoch = modified.duration_since(UNIX_EPOCH).ok()?;
    u64::try_from(since_epoch.as_nanos()).ok()
}

/// The records one `sync_hierarchy` run reads and writes.
///
/// Two sets, because they answer different questions. `remembered` comes from
/// the previous run's file and is never written to during this run, so a record
/// is only ever reused on the strength of a completed earlier run. `confirmed`
/// collects what this run proved and becomes the file it leaves behind, which is
/// why the file is written once after the materialization loop rather than from
/// the workers: a run that ends part way leaves the previous run's records
/// rather than a partial set.
pub(super) struct OutputCache {
    /// The file this cache reads at the start of a run and writes at its end.
    file: PathBuf,
    /// Schema ref emitted into the cache file (relative path), when known.
    schema_ref: Option<String>,
    /// Records loaded from `file`, which this run reads and never changes.
    remembered: BTreeMap<String, OutputRecord>,
    /// Records this run established, written out by [`Self::flush`].
    confirmed: Mutex<BTreeMap<String, OutputRecord>>,
}

/// Computes a relative JSON path from `from_file` to `to_file` using `/`.
pub(crate) fn relative_json_ref(from_file: &Path, to_file: &Path) -> String {
    mediapm_utils::path::relative_json_ref(from_file, to_file)
}

impl OutputCache {
    /// Load the records this workspace was left with.
    ///
    /// A missing file, an unreadable one, one that is not JSON, and one written
    /// by another format version all produce the same empty cache, with a note
    /// for the cases a person could act on. A file naming no version at all
    /// produces it too: the version is what says whose numbers these are, so a
    /// file without one describes nothing this build can reuse.
    ///
    /// Opening has no side effect on the disk: it reads, or it does not.
    pub(super) fn open(paths: &MediaPmPaths) -> Self {
        let file = cache_file_path(paths);
        let schema_ref = paths.schema_export_dir.as_ref().map(|dir| {
            relative_json_ref(
                &file,
                &dir.join("cache-workspace-materialization").join("v2.schema.json"),
            )
        });
        let remembered = Self::read_file(&file);
        Self { file, schema_ref, remembered, confirmed: Mutex::new(BTreeMap::new()) }
    }

    /// Reads `file`, answering an empty map for anything that is absent or
    /// unusable.
    ///
    /// One answer covers every case because the caller has one recovery: read
    /// the outputs again and write the records in the current shape. A warning
    /// separates the cases that leave a file behind unread, so a shape that
    /// keeps arriving stays visible in the logs.
    fn read_file(file: &Path) -> BTreeMap<String, OutputRecord> {
        let bytes = match std::fs::read(file) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return BTreeMap::new();
            }
            Err(error) => {
                warn!("ignoring unreadable materialization cache '{}': {error}", file.display());
                return BTreeMap::new();
            }
        };
        let parsed = match serde_json::from_slice::<CacheFile>(&bytes) {
            Ok(parsed) => parsed,
            Err(error) => {
                warn!("ignoring malformed materialization cache '{}': {error}", file.display());
                return BTreeMap::new();
            }
        };
        if parsed.version != CACHE_VERSION {
            warn!(
                "ignoring materialization cache '{}': it is version {} and this build reads \
                 version {CACHE_VERSION}",
                file.display(),
                parsed.version
            );
            return BTreeMap::new();
        }
        parsed.outputs
    }

    /// Whether a remembered record still describes `relative_path`.
    ///
    /// All four numbers have to agree. The hash says which content, the length
    /// says the file is still that long, and the modification time says the
    /// bytes have not moved since. A file whose modification time cannot be
    /// read answers `false` without consulting the map, because there is no
    /// number to compare.
    pub(super) fn is_current(
        &self,
        relative_path: &str,
        hash: &Hash,
        len: u64,
        mtime_nanos: Option<u64>,
    ) -> bool {
        let Some(mtime_nanos) = mtime_nanos else {
            return false;
        };
        self.remembered.get(relative_path).is_some_and(|record| {
            record.hash == hash.to_string()
                && record.len == len
                && record.mtime_nanos == mtime_nanos
        })
    }

    /// Record that an output was just written from `hash`, or just verified to
    /// hold `hash`.
    ///
    /// Both callers know the content without reading it, which is what makes a
    /// stamp here sound rather than a guess: the write path produced the file
    /// from those bytes and the check path compared those bytes.
    ///
    /// A file whose modification time cannot be read is not stamped at all. The
    /// alternative, a stamp that compares equal against anything, would turn a
    /// filesystem that does not report modification times into a library that
    /// is never verified again.
    pub(super) fn confirm(
        &self,
        relative_path: &str,
        hash: &Hash,
        len: u64,
        mtime_nanos: Option<u64>,
    ) {
        let Some(mtime_nanos) = mtime_nanos else {
            return;
        };
        let mut confirmed = match self.confirmed.lock() {
            Ok(confirmed) => confirmed,
            Err(poisoned) => poisoned.into_inner(),
        };
        // A later confirmation of the same bytes does not change where they
        // came from: the verification pass re-stamps a file the write path
        // already proved, and dropping the provenance there would make the
        // next run inflate the pack again. A record naming other bytes keeps
        // nothing, because its source describes content this one is not.
        let hash_text = hash.to_string();
        let zip_member_source = self
            .remembered
            .get(relative_path)
            .filter(|record| record.hash == hash_text)
            .and_then(|record| record.zip_member_source.clone());
        confirmed.insert(
            relative_path.to_string(),
            OutputRecord { hash: hash_text, len, mtime_nanos, zip_member_source },
        );
    }

    /// Record that `relative_path` was just written from the ZIP member named
    /// by `zip_member_source` (the pack hash and member name, joined with
    /// `:`), so a later run can decide it without inflating the pack.
    ///
    /// The hash, length and modification time mean what they do in
    /// [`Self::confirm`]; the source is what makes them reusable for a member
    /// whose bytes are only knowable by extraction.
    pub(super) fn confirm_zip_member(
        &self,
        relative_path: &str,
        hash: &Hash,
        len: u64,
        mtime_nanos: Option<u64>,
        zip_member_source: &str,
    ) {
        let Some(mtime_nanos) = mtime_nanos else {
            return;
        };
        let mut confirmed = match self.confirmed.lock() {
            Ok(confirmed) => confirmed,
            Err(poisoned) => poisoned.into_inner(),
        };
        confirmed.insert(
            relative_path.to_string(),
            OutputRecord {
                hash: hash.to_string(),
                len,
                mtime_nanos,
                zip_member_source: Some(zip_member_source.to_string()),
            },
        );
    }

    /// The recorded hash for `relative_path` when it was written from this
    /// same pack and member and still holds the recorded length and
    /// modification time.
    ///
    /// `None` means the answer has to come from the bytes: no record, a record
    /// from another source, one describing another file, or a filesystem that
    /// reports no modification time. A hash that does not parse reads the
    /// same way, because a record this build cannot interpret proves nothing.
    pub(super) fn current_zip_member(
        &self,
        relative_path: &str,
        zip_member_source: &str,
        len: u64,
        mtime_nanos: Option<u64>,
    ) -> Option<Hash> {
        let mtime_nanos = mtime_nanos?;
        let record = self.remembered.get(relative_path)?;
        if record.zip_member_source.as_deref() != Some(zip_member_source)
            || record.len != len
            || record.mtime_nanos != mtime_nanos
        {
            return None;
        }
        record.hash.parse().ok()
    }

    /// Write this run's records, and only this run's.
    ///
    /// The file holds what the last run verified. Paths this run never
    /// confirmed are dropped rather than carried forward, so the file tracks
    /// the library instead of growing for as long as the workspace lives,
    /// except when this run confirmed nothing at all: a run that verified no
    /// path has nothing of its own to publish, and it leaves the previous
    /// file standing rather than replacing a populated proof with an empty
    /// map. An idempotency re-run is exactly that case, and overwriting here
    /// would make the run after it re-read the library this cache exists to
    /// spare. A removal-only run confirms nothing too, so the guard skips the
    /// write and the removed paths' records persist on disk until the next
    /// confirming run — a corner that is decision-dead ([`Self::is_current`]
    /// is consulted only after the target exists with matching length) and
    /// self-healing (any later confirming flush wholesale-replaces the map).
    /// A first run over a workspace with no file writes its records
    /// normally, because there is no previous proof to preserve.
    ///
    /// # Errors
    ///
    /// Returns the I/O failure that stopped the write. The caller reports it and
    /// carries on, because the records are a cache and a run that cannot write
    /// one is still a run that verified the library.
    pub(super) fn flush(&self) -> Result<(), MediaPmError> {
        let confirmed = match self.confirmed.lock() {
            Ok(confirmed) => confirmed.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        if confirmed.is_empty() && self.file.exists() {
            // Nothing was verified this run: the previous proof stands.
            return Ok(());
        }
        Self::write_file(&self.file, &confirmed, self.schema_ref.clone())
    }

    /// Writes `records` to `file`, through the shared atomic publish.
    ///
    /// A run killed mid-write leaves the previous records rather than half of
    /// this run's. The parent is created here, because the publish creates
    /// nothing.
    ///
    /// # Errors
    ///
    /// Returns the I/O failure that stopped the write, or the encode failure
    /// that stopped it earlier.
    fn write_file(
        file: &Path,
        records: &BTreeMap<String, OutputRecord>,
        schema_ref: Option<String>,
    ) -> Result<(), MediaPmError> {
        let directory = file.parent().unwrap_or(Path::new("."));
        if let Err(source) = std::fs::create_dir_all(directory) {
            return Err(MediaPmError::Io {
                operation: "creating the materialization cache directory".to_string(),
                path: directory.to_path_buf(),
                source,
            });
        }
        let bytes = serde_json::to_vec_pretty(&CacheFile {
            schema: schema_ref,
            version: CACHE_VERSION,
            outputs: records.clone(),
        })
        .map_err(|error| {
            MediaPmError::Workflow(format!("encoding the materialization cache failed: {error}"))
        })?;

        if std::fs::read(file).ok().as_deref() == Some(bytes.as_slice()) {
            return Ok(());
        }
        mediapm_utils::fs::write_bytes_atomically(file, &bytes).map_err(|source| MediaPmError::Io {
            operation: "publishing the materialization cache".to_string(),
            path: file.to_path_buf(),
            source,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Writes `bytes` where a workspace's record cache goes and answers the
    /// cache a run would then open.
    fn cache_over(paths: &MediaPmPaths, bytes: &[u8]) -> OutputCache {
        let file = cache_file_path(paths);
        std::fs::create_dir_all(file.parent().expect("the cache path names a directory")).unwrap();
        std::fs::write(&file, bytes).expect("the cache file is writable");
        OutputCache::open(paths)
    }

    /// A workspace nothing has run against, which is the state a fresh one
    /// starts in and the state every unusable cache file falls back to.
    fn empty_workspace() -> (mediapm_utils::temp::ManagedTempDir, MediaPmPaths) {
        let root = mediapm_utils::temp::output_dir().unwrap();
        let paths = MediaPmPaths::from_root(root.path());
        (root, paths)
    }

    /// A record file this build writes, with the numbers a run would leave
    /// behind.
    fn current_record_file(relative_path: &str) -> Vec<u8> {
        serde_json::to_vec_pretty(&CacheFile {
            schema: None,
            version: CACHE_VERSION,
            outputs: BTreeMap::from([(
                relative_path.to_string(),
                OutputRecord {
                    hash: "blake3:recorded".to_string(),
                    len: 7,
                    mtime_nanos: 7,
                    zip_member_source: None,
                },
            )]),
        })
        .unwrap()
    }

    /// A file carrying a version this build does not read is read as carrying
    /// no records rather than as the wrong numbers.
    ///
    /// Two versions matter. A later one is the field-adds-without-a-bump
    /// failure: entries matched against a hash a file does not have, which is a
    /// silent skip rather than a re-read. An earlier one is the record a build
    /// left under this name before the format moved, whose numbers describe the
    /// same library in a shape this build does not read.
    #[test]
    fn a_cache_from_another_version_is_read_as_empty() {
        let (_workspace, paths) = empty_workspace();
        let later = serde_json::to_vec_pretty(&CacheFile {
            schema: None,
            version: CACHE_VERSION + 1,
            outputs: BTreeMap::from([(
                "song".to_string(),
                OutputRecord {
                    hash: "blake3:nonsense".to_string(),
                    len: 7,
                    mtime_nanos: 7,
                    zip_member_source: None,
                },
            )]),
        })
        .unwrap();
        let earlier = br#"{"version": 1, "outputs": {"song": {"hash": "blake3:earlier", "len": 7, "mtime_nanos": 7}}}"#;

        for (label, bytes) in
            [("a later version", later.as_slice()), ("version 1", earlier.as_slice())]
        {
            let cache = cache_over(&paths, bytes);
            let record = cache.remembered.get("song");
            assert!(
                record.is_none(),
                "{label} has to cost a re-read, not a skip on numbers it never checked: {record:?}"
            );
        }
    }

    /// A file that is empty, or that is not JSON at all, costs the re-read a
    /// missing file costs.
    ///
    /// A cache is a file a person is free to truncate, and an interrupted write
    /// is the same shape. Neither may end a run: the answer is an empty cache,
    /// which is the state a workspace starts in.
    #[test]
    fn an_empty_or_malformed_file_is_read_as_no_records() {
        let (_workspace, paths) = empty_workspace();
        for (label, bytes) in [("empty", b"".as_slice()), ("malformed", b"{ \"outputs\": ")] {
            let cache = cache_over(&paths, bytes);
            assert!(
                cache.remembered.is_empty(),
                "a {label} cache file has to read as no records rather than fail the run: \
                 {:?}",
                cache.remembered
            );
        }
    }

    /// A file naming no version at all holds nothing this build can reuse.
    ///
    /// The version is what says whose numbers these are. A hand-written file
    /// that leaves it out states no format, so its numbers cannot be compared
    /// against records this build derived, and the run reads the outputs again
    /// instead of trusting them.
    #[test]
    fn a_file_naming_no_version_is_read_as_empty() {
        let (_workspace, paths) = empty_workspace();
        let unversioned = br#"{"outputs": {"song": {"hash": "h", "len": 7, "mtime_nanos": 7}}}"#;
        let cache = cache_over(&paths, unversioned);

        assert!(
            cache.remembered.is_empty(),
            "a file that names no version has to cost a re-read: {:?}",
            cache.remembered
        );
    }

    /// A record this run confirms reaches the file through `flush`, and the next
    /// run reads it back out of `outputs`.
    ///
    /// The file is the only thing that carries a record between runs, so this is
    /// the round trip the whole cache rests on.
    #[test]
    fn a_confirmed_record_reaches_the_next_run_through_the_file() {
        let (_workspace, paths) = empty_workspace();
        let cache = cache_over(&paths, &current_record_file("song"));

        cache.confirm("other", &Hash::from_content(b"seven!"), 7, Some(7));
        cache.flush().expect("flush");

        let reopened = OutputCache::open(&paths);
        assert!(
            reopened.is_current("other", &Hash::from_content(b"seven!"), 7, Some(7)),
            "a record written by one run has to answer the next one: {:?}",
            reopened.remembered
        );
        assert!(
            !reopened.is_current("song", &Hash::from_content(b"seven!"), 7, Some(7)),
            "a path this run never confirmed is dropped rather than carried forward: {:?}",
            reopened.remembered
        );
    }

    /// The record cache names the shape it writes: a version and the records,
    /// under `outputs`.
    ///
    /// A reader opening the file learns which format wrote these numbers before
    /// trusting one, and the field name says what a record is rather than what
    /// a run concluded about it.
    #[test]
    fn the_materialization_cache_names_its_records_outputs() {
        let (_workspace, paths) = empty_workspace();
        let cache = cache_over(&paths, &[]);
        cache.confirm("song", &Hash::from_content(b"seven!"), 7, Some(7));
        cache.flush().expect("flush");

        let text =
            std::fs::read_to_string(cache_file_path(&paths)).expect("the run wrote the cache file");
        let parsed: serde_json::Value = serde_json::from_str(&text).expect("the cache is json");
        let mut keys: Vec<&str> = parsed
            .as_object()
            .expect("the cache file is an object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["$schema", "outputs", "version"],
            "the file holds schema ref, version, and the records: {text}"
        );
        assert_eq!(
            parsed["$schema"],
            serde_json::json!(
                "../../schemas/mediapm/cache-workspace-materialization/v2.schema.json"
            ),
            "the cache emits a relative schema ref: {text}"
        );
        assert_eq!(
            parsed["version"],
            serde_json::json!(2),
            "the file names the format version it carries: {text}"
        );
        assert_eq!(
            parsed["outputs"]["song"]["hash"],
            serde_json::json!(Hash::from_content(b"seven!").to_string()),
            "every record lives under `outputs`: {text}"
        );
    }

    /// A run that confirmed nothing leaves the file the previous run wrote.
    ///
    /// The file holds what the last run verified. An idempotency re-run
    /// confirms nothing (every output was already correct and no path was
    /// read), and overwriting the file with an empty map at that point would
    /// discard the proof the first run paid for, so the run after it re-reads
    /// the whole library. The guard is the file's own existence: with nothing
    /// confirmed there is nothing to publish, and the previous publish still
    /// describes the library.
    #[test]
    fn a_flush_with_no_confirmations_leaves_the_previous_file_alone() {
        let (_workspace, paths) = empty_workspace();
        {
            let cache = OutputCache::open(&paths);
            cache.confirm("music/a.mp4", &Hash::from_content(b"video!"), 6, Some(6));
            cache.flush().expect("the first run writes what it proved");
        }
        {
            let cache = OutputCache::open(&paths);
            cache.flush().expect("a run that proved nothing still flushes");
        }

        let text = std::fs::read_to_string(cache_file_path(&paths)).expect("the cache file exists");
        assert!(
            text.contains("music/a.mp4"),
            "a run that confirmed nothing must leave the previous run's records in place: {text}"
        );
    }

    /// Every readable cache version exports a schema with the right shape.
    /// v1 is historical (version 1 envelope, no `zip_member_source`) and is
    /// warn-and-ignored on read; v2 is the current format.
    #[test]
    fn json_schema_values_cover_v1_historical_and_v2_current() {
        fn record_properties(
            root: &serde_json::Value,
        ) -> &serde_json::Map<String, serde_json::Value> {
            let additional_properties = root
                .pointer("/properties/outputs/additionalProperties")
                .expect("outputs.additionalProperties");
            let schema = if let Some(reference) =
                additional_properties.get("$ref").and_then(|s| s.as_str())
            {
                let name = reference.rsplit('/').next().expect("$ref name");
                root.pointer(&format!("/$defs/{name}"))
                    .unwrap_or_else(|| panic!("missing $defs/{name}"))
            } else {
                additional_properties
            };
            schema.get("properties").and_then(|v| v.as_object()).expect("output record properties")
        }

        let values = json_schema_values();
        let versions: Vec<u32> = values.iter().map(|(v, _)| *v).collect();
        assert_eq!(versions, vec![1, 2]);

        let v1 = &values[0].1;
        let v2 = &values[1].1;
        for (label, schema, version) in [("v1", v1, 1u32), ("v2", v2, 2u32)] {
            assert_eq!(
                schema.get("$schema").and_then(|v| v.as_str()),
                Some("https://json-schema.org/draft/2020-12/schema"),
                "{label} meta-schema"
            );
            let title = schema.get("title").and_then(|v| v.as_str()).unwrap_or_default();
            assert!(title.contains(&format!("v{version}")), "{label} title: {title}");
            let description =
                schema.get("description").and_then(|v| v.as_str()).unwrap_or_default();
            assert!(
                description.contains(&format!("version {version}")),
                "{label} description: {description}"
            );
        }

        let v1_props = v1.get("properties").and_then(|v| v.as_object()).expect("v1 properties");
        assert_eq!(
            v1_props.get("version").and_then(|v| v.get("const")),
            Some(&serde_json::json!(1))
        );
        let v1_output_props = record_properties(v1);
        assert!(v1_output_props.contains_key("hash"));
        assert!(v1_output_props.contains_key("len"));
        assert!(v1_output_props.contains_key("mtime_nanos"));
        assert!(
            !v1_output_props.contains_key("zip_member_source"),
            "v1 historical record must not have zip_member_source"
        );

        let v2_props = v2.get("properties").and_then(|v| v.as_object()).expect("v2 properties");
        assert_eq!(
            v2_props.get("version").and_then(|v| v.get("const")),
            Some(&serde_json::json!(2))
        );
        let v2_output_props = record_properties(v2);
        assert!(
            v2_output_props.contains_key("zip_member_source"),
            "v2 record must include zip_member_source"
        );
    }
}

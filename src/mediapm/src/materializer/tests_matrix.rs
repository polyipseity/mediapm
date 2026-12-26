//! Table-driven decision matrix for materialization reuse/skip.
//!
//! Each case names one target state and pins the `planned_file_is_current`
//! decision that drives skip vs. rewrite. The cases go through the real
//! decision function on a real temp filesystem so file type, metadata, and
//! recorded-hash checks are exercised together.

use super::outputs::OutputCache;
use super::tests_common::open_hierarchy_cas;
use super::*;
use crate::config::ManagedFileRecord;
use crate::paths::MediaPmPaths;

/// Builds a shared-state/context pair for one matrix case.
fn make_shared_state(
    hierarchy_root: PathBuf,
    cas: FileSystemCas,
    recorded_hashes: BTreeMap<String, String>,
    paths: &MediaPmPaths,
) -> SyncSharedState {
    SyncSharedState {
        hierarchy_root,
        cas,
        cas_read_verifies: false,
        flattened: Vec::new(),
        materialization_order: vec![MaterializationMethod::Copy],
        notices: std::sync::Mutex::new(Vec::new()),
        recorded_hashes,
        outputs: OutputCache::open(paths),
        tally: FileTally::new(None),
    }
}

/// Builds one planned file pointing at `target` with the given expected hash.
fn planned_file(relative: &str, target: PathBuf, expected_hash: Hash, bytes: &[u8]) -> PlannedFile {
    PlannedFile {
        relative: relative.to_string(),
        target,
        expected_hash,
        expected_len: bytes.len() as u64,
        record: ManagedFileRecord {
            media_id: "m".to_string(),
            variant: "default".to_string(),
            hash: expected_hash.to_string(),
        },
        source: FileSource::GeneratedBytes { bytes: bytes.to_vec() },
        zip_provenance: None,
    }
}

struct DecisionCase {
    name: &'static str,
    /// Recorded hash stored in state for the relative path.
    recorded_hash: Option<Hash>,
    /// Setup the target path before the decision. Receives (target, expected bytes).
    setup: fn(&Path, &[u8]),
    /// Whether the file should be considered current (skip/reuse).
    expected_current: bool,
}

fn setup_missing(_target: &Path, _bytes: &[u8]) {
    // No file created.
}

fn setup_wrong_type(target: &Path, _bytes: &[u8]) {
    std::fs::create_dir_all(target).expect("create directory at target path");
}

fn setup_wrong_hash_or_len(target: &Path, _bytes: &[u8]) {
    // Different length (and different content) so the length/hash guard catches it.
    std::fs::write(target, b"other").expect("write wrong content");
}

fn setup_correct(target: &Path, bytes: &[u8]) {
    std::fs::write(target, bytes).expect("write expected content");
}

#[tokio::test]
async fn materialization_decision_matrix() {
    let cases = [
        DecisionCase {
            name: "missing_target",
            recorded_hash: Some(Hash::from_content(b"expected")),
            setup: setup_missing,
            expected_current: false,
        },
        DecisionCase {
            name: "wrong_type_directory",
            recorded_hash: Some(Hash::from_content(b"expected")),
            setup: setup_wrong_type,
            expected_current: false,
        },
        DecisionCase {
            name: "stale_record_hash_mismatch",
            recorded_hash: Some(Hash::from_content(b"stale-different-record")),
            setup: setup_correct,
            expected_current: false,
        },
        DecisionCase {
            name: "wrong_hash_or_len",
            recorded_hash: Some(Hash::from_content(b"expected")),
            setup: setup_wrong_hash_or_len,
            expected_current: false,
        },
        DecisionCase {
            name: "correct_reuse_skip",
            recorded_hash: Some(Hash::from_content(b"expected")),
            setup: setup_correct,
            expected_current: true,
        },
    ];

    for case in cases {
        let root = mediapm_utils::temp::output_dir().unwrap();
        let paths = MediaPmPaths::from_root(root.path());
        let cas = open_hierarchy_cas(&paths).await;
        let bytes = b"expected";
        let expected_hash = Hash::from_content(bytes);
        let relative = "song.bin";
        let target = paths.hierarchy_root_dir.join(relative);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        (case.setup)(&target, bytes);

        let recorded_hashes = case
            .recorded_hash
            .map(|hash| (relative.to_string(), hash.to_string()))
            .into_iter()
            .collect();
        let shared =
            make_shared_state(paths.hierarchy_root_dir.clone(), cas, recorded_hashes, &paths);
        let file = planned_file(relative, target, expected_hash, bytes);

        let actual = shared.planned_file_is_current(&file).await;
        assert_eq!(
            actual, case.expected_current,
            "case '{}': unexpected materialization decision",
            case.name
        );
    }
}

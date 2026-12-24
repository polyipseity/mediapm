//! Persisted progress of the conductor maintenance loop.
//!
//! A maintenance pass can walk a large library and a large CAS store, and it
//! stops at safe boundaries whenever foreground work needs `state_gate` or the
//! process is shutting down. Restarting such a pass from its first work unit
//! every time would mean a busy workspace never finishes one, so the pass
//! records the last completed unit here and resumes after it.
//!
//! # Why persisted
//!
//! The pause can outlive the process: the foreground run that needed the gate
//! may be the last thing a short-lived CLI does before exiting. Keeping the
//! resume point on disk lets the next invocation continue instead of repeating
//! the work, and it keeps the state file and the cursor describing the same
//! point in one pass.
//!
//! # Why deleting it is safe
//!
//! Every work unit is idempotent. Refreshing a reachable instance's clock and
//! evicting an expired unreachable one are decisions re-derived from the same
//! state, and deleting an orphan hash is a no-op once the hash is gone. The
//! cursor is therefore only a lower bound on progress: a missing, unreadable,
//! corrupt, wrong-version, or deleted cursor restarts a safe full pass, and
//! every failure is logged with its reason rather than failing maintenance.
//!
//! It lives under the workspace cache root (`<cache>/conductor/maintenance.json`),
//! never in a configuration document (`mediapm.ncl`, `conductor.ncl`, generated
//! docs, `.env*`, schema exports) or a state file (`state.json`,
//! `state.conductor.json`, `auth.json`): it is disposable bookkeeping, not user
//! intent or orchestration state.

use std::io;
use std::path::Path;
use std::sync::Arc;

use mediapm_utils::dir_gate::DirGate;
use serde::{Deserialize, Serialize};

/// Version of the on-disk cursor document.
///
/// A cursor written by another version is ignored rather than guessed at; the
/// version is an integer because it is a persisted scheme, not a package
/// version.
pub(crate) const MAINTENANCE_CURSOR_VERSION: u64 = 1;

/// Which part of the state cycle a paused pass was in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MaintenancePhase {
    /// Instance pruning: the walk over recorded tool-call instances.
    Instances,
    /// Root-set collection and orphan CAS blob reclamation.
    Orphans,
}

/// Where a paused conductor maintenance pass resumes.
///
/// `after` names the last completed work unit inside [`Self::phase`]: the
/// instance key for [`MaintenancePhase::Instances`], the orphan hash for
/// [`MaintenancePhase::Orphans`]. A phase with no `after` starts at its first
/// unit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MaintenanceCursor {
    /// On-disk schema version, [`MAINTENANCE_CURSOR_VERSION`].
    pub(crate) version: u64,
    /// Phase the pass was executing.
    pub(crate) phase: MaintenancePhase,
    /// Last completed unit in that phase.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) after: Option<String>,
}

impl MaintenanceCursor {
    /// A cursor resuming after one completed unit.
    pub(crate) fn new(phase: MaintenancePhase, after: String) -> Self {
        Self { version: MAINTENANCE_CURSOR_VERSION, phase, after: Some(after) }
    }
}

/// Reads the cursor, treating every failure as "no cursor".
///
/// Absence is the normal state after a completed pass. A corrupt or
/// future-version document is logged and ignored: maintenance is not a reason
/// to fail a workflow, and repeating a pass is always safe.
pub(crate) fn load_cursor(path: &Path) -> Option<MaintenanceCursor> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return None,
        Err(error) => {
            tracing::warn!(
                "ignoring conductor maintenance cursor at {}: cannot read it: {error}",
                path.display()
            );
            return None;
        }
    };
    let cursor: MaintenanceCursor = match serde_json::from_slice(&bytes) {
        Ok(cursor) => cursor,
        Err(error) => {
            tracing::warn!(
                "ignoring conductor maintenance cursor at {}: cannot parse it: {error}",
                path.display()
            );
            return None;
        }
    };
    if cursor.version != MAINTENANCE_CURSOR_VERSION {
        tracing::warn!(
            "ignoring conductor maintenance cursor at {}: version {} is not {}",
            path.display(),
            cursor.version,
            MAINTENANCE_CURSOR_VERSION
        );
        return None;
    }
    Some(cursor)
}

/// Publishes the cursor atomically under the runtime gate.
///
/// The gate is the same lease the state save takes: cursor writes are
/// serialized with the state save, and once shutdown closes the gate they are
/// refused. While the gate is open, `create_dir_all` can still recreate a
/// directory an owner removed behind its back, exactly as the state save can;
/// the guarantee is the shared lease and the refusal after close, not immunity
/// to an external removal.
pub(crate) async fn save_cursor(
    path: &Path,
    gate: &Arc<DirGate>,
    cursor: &MaintenanceCursor,
) -> io::Result<()> {
    let bytes = serde_json::to_vec_pretty(cursor).map_err(io::Error::other)?;
    let target = path.to_path_buf();
    gate.run(move || {
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        mediapm_utils::fs::write_bytes_atomically(&target, &bytes)
    })
    .await
}

/// Removes the cursor after a completed pass.
///
/// A cursor that is already gone is success: the postcondition is that no
/// cursor remains, not that this call removed one.
pub(crate) async fn clear_cursor(path: &Path, gate: &Arc<DirGate>) -> io::Result<()> {
    let target = path.to_path_buf();
    gate.run(move || match std::fs::remove_file(&target) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cursor_path(dir: &Path) -> std::path::PathBuf {
        let cache_root = crate::cache::workspace_cache_root(dir);
        crate::cache::maintenance_cursor_path(&cache_root)
    }

    #[test]
    fn a_cursor_round_trips_through_the_document() {
        for phase in [MaintenancePhase::Instances, MaintenancePhase::Orphans] {
            let cursor = MaintenanceCursor::new(phase, "marker".to_string());
            let bytes = serde_json::to_vec(&cursor).expect("encode cursor");
            let decoded: MaintenanceCursor = serde_json::from_slice(&bytes).expect("decode");
            assert_eq!(decoded, cursor);
        }
    }

    #[test]
    fn a_missing_cursor_is_absent() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        assert_eq!(load_cursor(&cursor_path(dir.path())), None);
    }

    #[test]
    fn a_corrupt_cursor_is_ignored() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let path = cursor_path(dir.path());
        std::fs::create_dir_all(path.parent().expect("parent")).expect("create dir");
        std::fs::write(&path, b"{ not json").expect("write corrupt cursor");
        assert_eq!(load_cursor(&path), None);
    }

    #[test]
    fn a_future_version_cursor_is_ignored() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let path = cursor_path(dir.path());
        std::fs::create_dir_all(path.parent().expect("parent")).expect("create dir");
        std::fs::write(&path, br#"{"version": 999, "phase": "orphans", "after": "aa"}"#)
            .expect("write future cursor");
        assert_eq!(load_cursor(&path), None);
    }

    #[test]
    fn an_unknown_phase_is_ignored() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let path = cursor_path(dir.path());
        std::fs::create_dir_all(path.parent().expect("parent")).expect("create dir");
        std::fs::write(&path, br#"{"version": 1, "phase": "unknown"}"#).expect("write cursor");
        assert_eq!(load_cursor(&path), None);
    }

    #[tokio::test]
    async fn a_saved_cursor_loads_and_clears() {
        let dir = mediapm_utils::temp::output_dir().expect("artifact dir");
        let path = cursor_path(dir.path());
        let gate = Arc::new(DirGate::new());

        save_cursor(&path, &gate, &MaintenanceCursor::new(MaintenancePhase::Orphans, "ab".into()))
            .await
            .expect("save cursor");
        assert_eq!(
            load_cursor(&path),
            Some(MaintenanceCursor::new(MaintenancePhase::Orphans, "ab".into()))
        );

        clear_cursor(&path, &gate).await.expect("clear cursor");
        assert_eq!(load_cursor(&path), None, "a completed pass leaves no cursor");
        clear_cursor(&path, &gate).await.expect("clearing an absent cursor is success");
    }
}

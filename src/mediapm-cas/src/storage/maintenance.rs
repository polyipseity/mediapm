//! Persisted cursor, trigger, and cooperation points for the CAS maintenance
//! loop.
//!
//! # Why the cursor is persisted
//!
//! One full maintenance pass walks every stored hash through the optimizer,
//! the blob-form collapse, and the constraint prune, so it can outlast the sync
//! that triggered it by minutes. Keeping the progress in memory only would
//! throw that work away whenever the process stops or the pass is paused, and
//! the next pass would start from the WAL again. The cursor records the last
//! completed unit in `<store root>/maintenance.json`, so a later pass resumes
//! where this one stopped.
//!
//! # Why it is non-critical
//!
//! The cursor decides *where to continue*, never *what is correct*. Every unit
//! it names is idempotent: the WAL consumer replays from its own checkpoint,
//! the optimizer only rewrites a target when the delta is smaller, the collapse
//! converges a target toward its recorded intent, and the prune only drops
//! facts the live set no longer supports. A missing, corrupt, deleted, or
//! wrong-version cursor therefore falls back to a full pass from the WAL, which
//! redoes work but cannot lose or corrupt an object. It is never stored in
//! config or state files for the same reason: it is a hint about unfinished
//! work, not a fact about the store.
//!
//! # Cooperation
//!
//! The loop yields at unit boundaries (one optimizer target, one collapse
//! blob, one prune target, one WAL entry) and records the unit in the cursor.
//! Foreground `put`/constraint writes are serialized only per file, so a yield
//! is what keeps them from waiting behind a whole pass. A pause or
//! [`BackgroundMaintenanceGuard`](crate::background::BackgroundMaintenanceGuard)
//! cancellation is observed at the same boundaries, so a stopped pass leaves a
//! cursor that is a lower bound on its progress: at worst a few units are
//! redone.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::error::CasError;
use crate::hash::Hash;

/// Name of the maintenance cursor inside the store root.
pub(crate) const MAINTENANCE_CURSOR_FILE: &str = "maintenance.json";

/// Integer version of the cursor document.
///
/// A scheme change bumps this integer and the reader treats every other value
/// as an absent cursor (a full pass), which is the non-critical contract.
pub(crate) const MAINTENANCE_CURSOR_VERSION: u32 = 1;

/// Units between cursor saves while a pass runs uninterrupted.
///
/// Saving after every unit would add one atomic file publish per hash to a
/// pass that touches thousands. A batch bounds the redo after an abrupt stop
/// to this many idempotent units, and a pause or phase change always saves
/// immediately, so the observed resume point is exact.
const SAVE_EVERY_UNITS: u64 = 32;

/// The ordered phases of one full maintenance pass.
///
/// The order is the pass order, so a resumed pass skips every phase before the
/// recorded one. `Ord` is derived from the declaration order on purpose.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MaintenancePhase {
    /// Replay committed WAL entries and materialize their objects.
    ///
    /// The cursor records only the phase here, not a position: the WAL's own
    /// persisted checkpoint is the single source of truth for how far replay
    /// got, and a second copy could disagree with it.
    #[default]
    Wal,
    /// Select a cheaper encoding for every live target.
    Optimizer,
    /// Drop the leftover physical form when a target holds both.
    Collapse,
    /// Drop constraints whose target or bases left the live set.
    Prune,
}

/// Where an interrupted pass stopped.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct MaintenanceProgress {
    /// Phase to continue with.
    pub(crate) phase: MaintenancePhase,
    /// Last completed hash of a hash phase; `None` starts the phase over.
    ///
    /// The pass sorts its targets and skips everything up to and including
    /// this hash, so a target added since the pause is still visited when it
    /// sorts after the marker.
    pub(crate) after: Option<Hash>,
}

/// On-disk shape of the cursor.
///
/// `version` is an integer and is checked exactly; `after` is the canonical
/// hex spelling of a hash. Unknown fields are ignored so a newer writer's
/// cursor still reads here, and any field this reader cannot make sense of
/// downgrades the whole cursor to absent.
#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[schemars(
    title = "mediapm CAS maintenance cursor v1",
    description = "CAS maintenance cursor (version 1). Generated schema; this file is machine-managed."
)]
struct CursorDocument {
    /// JSON Schema reference (relative path). Accepted and ignored on read.
    #[serde(default, rename = "$schema", skip_serializing_if = "Option::is_none")]
    #[schemars(rename = "$schema")]
    schema: Option<String>,
    /// On-disk schema version; always 1 for this record.
    version: u32,
    /// Phase the interrupted pass should continue with.
    phase: MaintenancePhase,
    /// Last completed hash in that phase, as canonical hex.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after: Option<String>,
}

/// Returns JSON Schemas for every readable CAS maintenance cursor version.
///
/// Each entry is `(version, schema)` for a version this build can read.
#[must_use]
pub fn json_schema_values() -> Vec<(u32, serde_json::Value)> {
    vec![(1, json_schema_value())]
}

fn json_schema_value() -> serde_json::Value {
    let mut value =
        serde_json::to_value(schemars::schema_for!(CursorDocument)).expect("schema serializes");
    if let Some(object) = value.as_object_mut() {
        object.insert(
            "title".to_owned(),
            serde_json::Value::String("mediapm CAS maintenance cursor v1".to_owned()),
        );
        object.insert(
            "description".to_owned(),
            serde_json::Value::String(
                "CAS maintenance cursor (version 1). Generated schema; this file is machine-managed."
                    .to_owned(),
            ),
        );
        if let Some(properties) = object.get_mut("properties").and_then(|v| v.as_object_mut()) {
            properties.insert(
                "version".to_owned(),
                serde_json::json!({
                    "type": "integer",
                    "const": 1,
                    "format": "uint32",
                    "minimum": 0,
                    "description": "On-disk schema version; always 1 for this record."
                }),
            );
        }
    }
    value
}

/// File-backed maintenance cursor at `<store root>/maintenance.json`.
#[derive(Debug, Clone)]
pub(crate) struct MaintenanceCursor {
    path: PathBuf,
    schema_file: Option<PathBuf>,
}

impl MaintenanceCursor {
    /// Cursor for the store rooted at `store_root`, writing `$schema` relative
    /// to the cursor file when `schema_file` is provided.
    pub(crate) fn with_schema_file(store_root: &Path, schema_file: Option<PathBuf>) -> Self {
        Self { path: store_root.join(MAINTENANCE_CURSOR_FILE), schema_file }
    }

    /// Path of the cursor file.
    #[cfg(test)]
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Read the cursor, or `None` when it is absent or unusable.
    ///
    /// Every failure is reported and then treated as "no cursor": the pass
    /// starts from the WAL, which is always safe. A missing file is the
    /// ordinary case (no interrupted pass) and is not reported.
    pub(crate) async fn load(&self) -> Option<MaintenanceProgress> {
        let bytes = match tokio::fs::read(&self.path).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
            Err(error) => {
                tracing::warn!(
                    path = %self.path.display(),
                    error = %error,
                    "maintenance cursor unreadable; starting a full pass"
                );
                return None;
            }
        };
        let document: CursorDocument = match serde_json::from_slice(&bytes) {
            Ok(document) => document,
            Err(error) => {
                tracing::warn!(
                    path = %self.path.display(),
                    error = %error,
                    "maintenance cursor is not a valid document; starting a full pass"
                );
                return None;
            }
        };
        if document.version != MAINTENANCE_CURSOR_VERSION {
            tracing::warn!(
                path = %self.path.display(),
                version = document.version,
                expected = MAINTENANCE_CURSOR_VERSION,
                "maintenance cursor has an unknown version; starting a full pass"
            );
            return None;
        }
        let after = match document.after {
            Some(hex) => match hex.parse::<Hash>() {
                Ok(hash) => Some(hash),
                Err(error) => {
                    tracing::warn!(
                        path = %self.path.display(),
                        error = %error,
                        "maintenance cursor names an unparsable hash; starting a full pass"
                    );
                    return None;
                }
            },
            None => None,
        };
        Some(MaintenanceProgress { phase: document.phase, after })
    }

    /// Publish `progress` atomically when the bytes change.
    ///
    /// An unchanged cursor keeps its inode and modification time, which avoids
    /// needless temp-file churn when a pass re-saves the same resume point.
    ///
    /// # Errors
    ///
    /// Returns an I/O error when the temporary cannot be written or renamed.
    /// Callers treat it as non-critical and keep running.
    pub(crate) async fn save(&self, progress: MaintenanceProgress) -> Result<(), CasError> {
        let schema = self
            .schema_file
            .as_deref()
            .map(|schema_file| mediapm_utils::path::relative_json_ref(&self.path, schema_file));
        let document = CursorDocument {
            schema,
            version: MAINTENANCE_CURSOR_VERSION,
            phase: progress.phase,
            after: progress.after.map(|hash| hash.to_hex()),
        };
        let bytes = serde_json::to_vec_pretty(&document)
            .map_err(|error| CasError::internal(format!("encode maintenance cursor: {error}")))?;
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            mediapm_utils::fs::write_bytes_if_changed(&path, &bytes)
        })
        .await
        .map_err(|error| CasError::internal(format!("join maintenance cursor write: {error}")))?
        .map_err(CasError::Io)
    }

    /// Remove the cursor after a completed pass.
    ///
    /// A missing file is the expected state and is not an error. Any other
    /// failure is reported and ignored: a leftover cursor only causes one
    /// redundant resume.
    pub(crate) async fn clear(&self) {
        match tokio::fs::remove_file(&self.path).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(
                    path = %self.path.display(),
                    error = %error,
                    "maintenance cursor could not be removed after a completed pass"
                );
            }
        }
    }
}

/// Cooperation points handed to one maintenance pass.
///
/// Owns the resume point, records each completed unit, and answers whether the
/// pass must stop. A pass without a cursor (an explicit
/// [`CasMaintenanceApi`](crate::api::CasMaintenanceApi) call) still uses it, so
/// there is one pass implementation and not two.
pub(crate) struct MaintenanceControl {
    cursor: Option<MaintenanceCursor>,
    pause: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    progress: Mutex<MaintenanceProgress>,
    units_since_save: AtomicU64,
}

impl MaintenanceControl {
    /// Control for the background pass: `resume` is where the last one
    /// stopped, `pause` is the loop's cooperation flag, and `cancelled` is the
    /// guard's shutdown flag.
    pub(crate) fn new(
        cursor: MaintenanceCursor,
        pause: Arc<AtomicBool>,
        cancelled: Arc<AtomicBool>,
        resume: MaintenanceProgress,
    ) -> Self {
        Self {
            cursor: Some(cursor),
            pause,
            cancelled,
            progress: Mutex::new(resume),
            units_since_save: AtomicU64::new(0),
        }
    }

    /// Control for a caller-invoked pass: no cursor to persist, never paused,
    /// and stopping only when the engine itself is cancelled.
    pub(crate) fn transient(cancelled: Arc<AtomicBool>) -> Self {
        Self {
            cursor: None,
            pause: Arc::new(AtomicBool::new(false)),
            cancelled,
            progress: Mutex::new(MaintenanceProgress::default()),
            units_since_save: AtomicU64::new(0),
        }
    }

    /// Resume point this pass started from.
    pub(crate) fn resume(&self) -> MaintenanceProgress {
        *self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Flag the WAL consumer polls between entries.
    pub(crate) fn pause_flag(&self) -> &AtomicBool {
        &self.pause
    }

    /// Whether the pass must stop before its next unit.
    pub(crate) fn should_stop(&self) -> bool {
        self.pause.load(Ordering::SeqCst) || self.cancelled.load(Ordering::SeqCst)
    }

    /// Enter `phase`, dropping the previous phase's hash marker.
    ///
    /// A phase change is always persisted: it is the coarsest resume point and
    /// costs one write per phase, not per unit.
    pub(crate) async fn begin(&self, phase: MaintenancePhase) {
        {
            let mut progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
            *progress = MaintenanceProgress { phase, after: None };
        }
        self.units_since_save.store(0, Ordering::SeqCst);
        self.save().await;
    }

    /// Record one completed unit of `phase` and return whether to stop.
    ///
    /// The cursor is saved when stopping (so the resume point is exact), on
    /// every phase change, and every [`SAVE_EVERY_UNITS`] units otherwise.
    /// Returns `true` when the pass must yield; the caller returns its partial
    /// outcome without error, leaving the cursor for the next pass.
    pub(crate) async fn unit_completed(&self, phase: MaintenancePhase, after: Hash) -> bool {
        {
            let mut progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
            *progress = MaintenanceProgress { phase, after: Some(after) };
        }
        let units = self.units_since_save.fetch_add(1, Ordering::SeqCst) + 1;
        let stop = self.should_stop();
        if stop || units.is_multiple_of(SAVE_EVERY_UNITS) {
            self.units_since_save.store(0, Ordering::SeqCst);
            self.save().await;
        }
        stop
    }

    /// Persist the current resume point.
    async fn save(&self) {
        let Some(cursor) = &self.cursor else {
            return;
        };
        let progress = self.resume();
        if let Err(error) = cursor.save(progress).await {
            // Non-critical by contract: the cursor is a hint, and the next
            // pass falls back to the WAL. Report instead of hiding it.
            tracing::warn!(error = %error, "maintenance cursor save failed; the pass continues");
        }
    }
}

/// Test hook that parks the loop inside a pass.
///
/// A test arms it, requests a pass, waits for [`entered`](Self::entered), and
/// only then releases it. Holding a pass open across several intervals is what
/// proves the next scheduled pass is armed from completion, not from the
/// pass's start, which a pass that finishes in one poll cannot show.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct PassGate {
    /// Signalled once when the loop enters the gate.
    pub(crate) entered: Notify,
    /// Signalled by the test to release the loop.
    pub(crate) release: Notify,
}

/// Shared state between the maintenance loop and its handles.
#[derive(Debug, Default)]
struct MaintenanceShared {
    /// A pass was requested since the last one started.
    requested: AtomicBool,
    /// Wakes the loop for a request.
    wake: Notify,
    /// Test/coordination flag that makes a running pass yield.
    ///
    /// Shared by `Arc` so the loop and every handle observe one flag.
    pause: Arc<AtomicBool>,
    /// Passes that ran to completion.
    completed_passes: AtomicU64,
    /// Passes the loop has started (test observation).
    #[cfg(test)]
    started_passes: AtomicU64,
    /// Passes the loop has returned (test observation).
    #[cfg(test)]
    finished_passes: AtomicU64,
    /// Armed gate that holds the next pass open (test hook).
    #[cfg(test)]
    pass_gate: Mutex<Option<Arc<PassGate>>>,
}

/// Handle to the maintenance loop: request a pass, pause it, observe it.
#[derive(Debug, Clone, Default)]
pub(crate) struct MaintenanceHandle {
    shared: Arc<MaintenanceShared>,
}

impl MaintenanceHandle {
    /// Ask the loop for a pass now.
    ///
    /// Requests coalesce: a request that arrives while a pass runs leaves the
    /// flag set, so one more pass runs afterwards. That is the safe direction
    /// because each pass is idempotent, and the caller cannot know when the
    /// running pass took its live-set snapshot.
    pub(crate) fn request(&self) {
        self.shared.requested.store(true, Ordering::SeqCst);
        self.shared.wake.notify_one();
    }

    /// Take a pending request, clearing it.
    pub(crate) fn take_request(&self) -> bool {
        self.shared.requested.swap(false, Ordering::SeqCst)
    }

    /// Wait for a request.
    pub(crate) async fn wait_for_wake(&self) {
        self.shared.wake.notified().await;
    }

    /// Ask a running pass to stop at its next unit boundary.
    #[cfg(test)]
    pub(crate) fn request_pause(&self) {
        self.shared.pause.store(true, Ordering::SeqCst);
    }

    /// Release a pause.
    #[cfg(test)]
    pub(crate) fn resume(&self) {
        self.shared.pause.store(false, Ordering::SeqCst);
    }

    /// Cooperation flag a pass polls.
    pub(crate) fn pause_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shared.pause)
    }

    /// Passes that ran to completion.
    pub(crate) fn completed_passes(&self) -> u64 {
        self.shared.completed_passes.load(Ordering::SeqCst)
    }

    /// Record one completed pass.
    pub(crate) fn record_completed_pass(&self) {
        self.shared.completed_passes.fetch_add(1, Ordering::SeqCst);
    }

    /// Record that the loop started a pass (test observation).
    #[cfg(test)]
    pub(crate) fn record_started_pass(&self) {
        self.shared.started_passes.fetch_add(1, Ordering::SeqCst);
    }

    /// Record that the loop's pass returned (test observation).
    #[cfg(test)]
    pub(crate) fn record_finished_pass(&self) {
        self.shared.finished_passes.fetch_add(1, Ordering::SeqCst);
    }

    /// Passes the loop has started.
    #[cfg(test)]
    pub(crate) fn started_passes(&self) -> u64 {
        self.shared.started_passes.load(Ordering::SeqCst)
    }

    /// Passes the loop has returned.
    #[cfg(test)]
    pub(crate) fn finished_passes(&self) -> u64 {
        self.shared.finished_passes.load(Ordering::SeqCst)
    }

    /// Arm a gate that holds the next pass until the test releases it.
    #[cfg(test)]
    pub(crate) fn arm_pass_gate(&self) -> Arc<PassGate> {
        let gate = Arc::new(PassGate::default());
        *self.shared.pass_gate.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(Arc::clone(&gate));
        gate
    }

    /// Hold the next pass at the armed gate, if any (the loop side of
    /// [`Self::arm_pass_gate`]).
    #[cfg(test)]
    pub(crate) async fn hold_at_pass_gate(&self) {
        // Bind the lock's result first: its guard must not live across the await.
        let gate = self.shared.pass_gate.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::Hash;

    fn cursor_in(root: &Path) -> MaintenanceCursor {
        MaintenanceCursor::with_schema_file(root, None)
    }

    #[tokio::test]
    async fn missing_cursor_loads_as_none() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        assert_eq!(cursor_in(dir.path()).load().await, None);
    }

    #[tokio::test]
    async fn cursor_round_trips_every_phase_and_marker() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cursor = cursor_in(dir.path());
        let hash = Hash::from_content(b"resume-marker");
        for phase in [
            MaintenancePhase::Wal,
            MaintenancePhase::Optimizer,
            MaintenancePhase::Collapse,
            MaintenancePhase::Prune,
        ] {
            for after in [None, Some(hash)] {
                let progress = MaintenanceProgress { phase, after };
                cursor.save(progress).await.unwrap();
                assert_eq!(cursor.load().await, Some(progress));
            }
        }
    }

    #[tokio::test]
    async fn cursor_writes_relative_schema_ref_and_ignores_unknown_schema_on_read() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let schema_file = dir
            .path()
            .join("schemas")
            .join("custom")
            .join("cas-maintenance")
            .join("v1.schema.json");
        std::fs::create_dir_all(schema_file.parent().unwrap()).unwrap();
        std::fs::write(&schema_file, b"{}\n").unwrap();

        let cursor = MaintenanceCursor::with_schema_file(dir.path(), Some(schema_file.clone()));
        let progress = MaintenanceProgress { phase: MaintenancePhase::Prune, after: None };
        cursor.save(progress).await.unwrap();

        let bytes = std::fs::read(cursor.path()).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let schema_ref = value["$schema"].as_str().expect("$schema string");
        let resolved = cursor.path().parent().unwrap().join(schema_ref);
        // The reference is relative (not absolute, not hard-coded to a default dir).
        assert!(
            !std::path::Path::new(schema_ref).is_absolute(),
            "schema ref must be relative: {schema_ref}"
        );
        assert_eq!(
            std::fs::canonicalize(&resolved).unwrap(),
            std::fs::canonicalize(&schema_file).unwrap(),
            "schema ref must resolve to the provided schema file"
        );

        // Unknown $schema values are accepted and ignored on read.
        let mut mutated = value.clone();
        mutated["$schema"] = serde_json::Value::String("unknown/location.json".to_owned());
        std::fs::write(cursor.path(), serde_json::to_vec_pretty(&mutated).unwrap()).unwrap();
        assert_eq!(cursor.load().await, Some(progress));
    }

    #[tokio::test]
    async fn corrupt_cursor_loads_as_none() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cursor = cursor_in(dir.path());
        tokio::fs::write(cursor.path(), b"{not json").await.unwrap();
        assert_eq!(cursor.load().await, None);
    }

    #[tokio::test]
    async fn wrong_version_cursor_loads_as_none() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cursor = cursor_in(dir.path());
        tokio::fs::write(
            cursor.path(),
            br#"{"version": 999, "phase": "optimizer", "after": null}"#,
        )
        .await
        .unwrap();
        assert_eq!(cursor.load().await, None);
    }

    #[tokio::test]
    async fn unknown_phase_cursor_loads_as_none() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cursor = cursor_in(dir.path());
        tokio::fs::write(cursor.path(), br#"{"version": 1, "phase": "future_phase"}"#)
            .await
            .unwrap();
        assert_eq!(cursor.load().await, None);
    }

    #[tokio::test]
    async fn unparsable_marker_cursor_loads_as_none() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cursor = cursor_in(dir.path());
        tokio::fs::write(
            cursor.path(),
            br#"{"version": 1, "phase": "collapse", "after": "not-a-hash"}"#,
        )
        .await
        .unwrap();
        assert_eq!(cursor.load().await, None);
    }

    #[tokio::test]
    async fn saved_cursor_is_removed_by_clear() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cursor = cursor_in(dir.path());
        cursor.save(MaintenanceProgress::default()).await.unwrap();
        assert!(cursor.path().exists());
        cursor.clear().await;
        assert!(!cursor.path().exists());
        // Clearing an absent cursor is the ordinary completed state.
        cursor.clear().await;
    }

    #[tokio::test]
    async fn control_records_units_and_stops_on_pause() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cursor = cursor_in(dir.path());
        let pause = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::new(AtomicBool::new(false));
        let control = MaintenanceControl::new(
            cursor.clone(),
            Arc::clone(&pause),
            cancelled,
            MaintenanceProgress::default(),
        );
        control.begin(MaintenancePhase::Optimizer).await;
        let first = Hash::from_content(b"first");
        assert!(!control.unit_completed(MaintenancePhase::Optimizer, first).await);
        pause.store(true, Ordering::SeqCst);
        let second = Hash::from_content(b"second");
        assert!(control.unit_completed(MaintenancePhase::Optimizer, second).await);
        assert_eq!(
            cursor.load().await,
            Some(MaintenanceProgress { phase: MaintenancePhase::Optimizer, after: Some(second) })
        );
    }

    #[tokio::test]
    async fn transient_control_has_no_cursor() {
        let dir = mediapm_utils::temp::output_dir().unwrap();
        let cancelled = Arc::new(AtomicBool::new(false));
        let control = MaintenanceControl::transient(cancelled);
        control.begin(MaintenancePhase::Prune).await;
        assert!(
            !dir.path().join(MAINTENANCE_CURSOR_FILE).exists(),
            "a transient pass must not write a cursor into an unrelated directory"
        );
    }

    /// Every readable cursor version has a schema and the current schema
    /// describes the current wire record.
    #[test]
    fn json_schema_values_cover_every_readable_cursor_version() {
        let values = json_schema_values();
        let versions: Vec<u32> = values.iter().map(|(version, _)| *version).collect();
        assert_eq!(versions, vec![1]);

        let schema = &values[0].1;
        assert_eq!(schema["title"], "mediapm CAS maintenance cursor v1");
        assert_eq!(schema["$schema"], "https://json-schema.org/draft/2020-12/schema");
        assert_eq!(schema["properties"]["version"]["const"], 1);
        assert!(schema["properties"]["phase"].is_object(), "phase schema present");
        assert!(schema["properties"]["after"].is_object(), "after schema present");
        let required = schema["required"].as_array().expect("required is array");
        assert!(required.iter().any(|v| v == "version"));
        assert!(required.iter().any(|v| v == "phase"));
    }
}

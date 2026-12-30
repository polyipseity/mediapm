//! Garbage collection orchestration for conductor.
//!
//! Conductor GC covers state-instance pruning, CAS orphan reclamation, and CAS
//! metadata maintenance. It is distinct from CAS-internal GC.
//!
//! # One cycle, two owners
//!
//! `run_conductor_gc` is the whole cycle, and only the operator path runs it:
//! the explicit `conductor gc` command and the `Conductor::run_gc` facade
//! method. The background maintenance loop runs `run_conductor_state_gc`
//! instead (the instance and orphan phases) and hands CAS maintenance to the
//! CAS store's own loop after it releases the state gate.
//!
//! Deleting a blob assumes every live byte is accounted for, and the two
//! paths establish that differently. An operator invoking `conductor gc`
//! asserts nothing is in flight. The maintenance loop has to read the account
//! off the document instead, which is what the root set is built from: every hash a
//! document names is declared in `external_data`
//! (`NickelDocument::validate_external_data_invariant` rejects a document that
//! names one without declaring it), and every byte a run produced
//! is a recorded instance output. The invariant is what makes the cycle safe
//! unattended, and it is enforced at load rather than discovered here: a
//! document that forgot a declaration fails when it is read, before a pass can
//! act on it.
//!
//! # What may be evicted
//!
//! Retention is decided by reachability, not by the clock alone. A run records
//! the instances it produced or hit as its seed
//! (`step_instances`), and the instances a live
//! workflow can still reach are found by walking that seed outward along the
//! edges the records already carry: a consumer's `materialized_inputs` name a
//! hash, and a producer's `outputs` name the hash it wrote, so the producer of
//! every input a reached instance binds is itself reached. Sharing widens the
//! closure and never narrows it.
//!
//! The grace period then applies only to what the walk did not reach, so a
//! superseded chain keeps its records and its blobs while a live consumer still
//! lists its bytes, and starts aging the moment that consumer re-runs onto
//! different inputs.
//!
//! The walk decides how long a record lives; the mode its capture spec recorded
//! decides whether the bytes outlive the producing instance. An output captured
//! with [`crate::config::SaveMode::False`] is not a root once its producer leaves the closure,
//! so the next pass reclaims the blob while the record waits out its grace
//! period. While the producer is still reachable those bytes stay rooted: the
//! loop runs independently of the application, and a pass landing between one
//! step's capture and the next step's read would otherwise delete bytes the
//! consumer is about to open. A record that carries no capture spec roots, and
//! an abstained pass keeps every output, because a spec or a walk that cannot
//! answer is not evidence that the bytes are disposable.
//!
//! Two rules keep a GC pass from destroying live work. A workflow declared in
//! the merged document but carrying no seed makes the whole pass abstain —
//! refreshing and evicting nothing, logged once — because a closure computed
//! from an absent seed would evict the entire store. And closure membership
//! outranks `invalidated_at`: a marked instance is still what some live consumer
//! reads today, so the marker must not become a deletion before the
//! re-execution that replaces it has run.

use std::collections::{BTreeMap, BTreeSet};

use mediapm_cas::{CasApi, CasMaintenanceApi, Hash, PruneReport};
use mediapm_utils::Timestamp;

use crate::derived_hash::DerivedHash;
use crate::error::ConductorError;
use crate::maintenance::{MaintenanceCursor, MaintenancePhase};
use crate::orchestration::protocol::UnifiedNickelDocument;

use crate::state::{CapturedOutput, ConductorState};

/// What one GC pass decided, as distinct from what it counted.
///
/// The counts in [`ConductorGcReport`] are all zero in two unrelated
/// situations: a pass that declined to walk, and a pass that walked a library
/// holding no instance. Only the first means the pass judged nothing, so the
/// two cannot be told apart by the numbers and this field says which happened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GcClassification {
    /// The walk ran, so the counts describe it.
    ///
    /// An empty library and a walked library whose every record is outside the
    /// closure both land here, and the counts separate them: no instances at
    /// all gives zero reachable and zero superseded, while a closure that
    /// missed everything gives zero reachable and a superseded count above
    /// zero.
    Classified,
    /// The pass refused to judge, because it could not trust the walk.
    ///
    /// Nothing was classified and nothing was evicted. Every output stayed
    /// rooted, because a walk the pass declined to use is no evidence that
    /// bytes are disposable.
    Abstained {
        /// What the pass could not vouch for, in words an operator can act on.
        reason: String,
    },
}

/// Aggregate report from one full conductor GC cycle.
///
/// There is no `Default`: a zeroed report is the report a walk that found
/// nothing produces, and handing one to a caller that never ran a walk would
/// state that as a fact.
#[derive(Debug, Clone)]
pub struct ConductorGcReport {
    /// Number of tool-call instances evicted by the TTL grace period.
    pub instances_removed: usize,
    /// Number of instances the reachability walk kept, whose
    /// `last_referenced_at` this pass refreshed.
    ///
    /// Zero when the pass abstains, because nothing was classified: the count
    /// is a statement about the walk, not about how many instances happen to
    /// exist. [`Self::classification`] is what tells the two apart.
    pub reachable_instances: usize,
    /// Number of recorded instances the walk did not reach.
    ///
    /// A superseded instance is not removed unless its grace period has
    /// expired, so this count can exceed [`Self::instances_removed`]. Zero when
    /// the pass abstains.
    pub superseded_instances: usize,
    /// What the pass decided, which the counts alone cannot express.
    pub classification: GcClassification,
    /// Number of orphan CAS blobs deleted.
    pub orphans_removed: usize,
    /// Result of the final CAS maintenance / constraint-pruning step.
    pub prune_report: PruneReport,
}

/// Computes the set of recorded instances a live workflow can still reach.
///
/// The seed is the union of every workflow's `live_instances` entry, restricted
/// to instances the store still holds — a seed naming an instance that has
/// already been evicted reaches nothing and is not counted. The walk then
/// follows, for every reached instance, each `materialized_inputs` hash to
/// every instance that recorded it as an output. Several producers of one hash
/// are all reached: the closure answers "who could a consumer be reading",
/// so a shared blob keeps every producer alive.
///
/// `invalidated_at` is not consulted. A marked instance is what a live consumer
/// reads today, so its record and its blobs stay until that consumer moves on
/// and the seven-day clock starts.
#[must_use]
pub(crate) fn reachability_closure(state: &ConductorState) -> BTreeSet<DerivedHash> {
    let mut producers: BTreeMap<Hash, Vec<DerivedHash>> = BTreeMap::new();
    for (instance_key, instance) in &state.tool_call_instances {
        for record in instance.outputs.values() {
            if let Some(hash) = record.hash_nk {
                producers.entry(hash).or_default().push(*instance_key);
            }
        }
    }

    let mut reached: BTreeSet<DerivedHash> = state
        .step_instances
        .values()
        .flat_map(|steps| steps.values())
        .filter(|key| state.tool_call_instances.contains_key(*key))
        .copied()
        .collect();
    let mut pending: Vec<DerivedHash> = reached.iter().copied().collect();
    while let Some(instance_key) = pending.pop() {
        let Some(instance) = state.tool_call_instances.get(&instance_key) else {
            continue;
        };
        for input in instance.materialized_inputs.values() {
            let Some(instance_keys) = producers.get(input) else {
                continue;
            };
            for producer in instance_keys {
                if reached.insert(*producer) {
                    pending.push(*producer);
                }
            }
        }
    }
    reached
}

/// Drops seed entries for workflows or steps the merged document no longer
/// declares.
///
/// A deleted workflow cannot run again, and a removed step cannot be scheduled
/// by the declared workflow, so keeping their seed entries would protect
/// instances that no longer participate in the declared work. Removing the
/// entry makes those instances unreachable, which is what starts their grace
/// period. This is declaration-based pruning and runs only when the pass can
/// vouch for the document (non-abstention).
///
/// Per-step pruning runs only when the workflow declares at least one step, so
/// a stub/underspecified workflow record with an empty step list does not cause
/// unrelated seeded entries to be discarded.
fn prune_seeds_for_removed_declarations(
    state: &mut ConductorState,
    unified: &UnifiedNickelDocument,
) {
    let workflows = &unified.workflows;
    state.step_instances.retain(|workflow, steps| {
        let Some(spec) = workflows.get(workflow) else {
            return false;
        };
        if !spec.steps.value().is_empty() {
            let declared: BTreeSet<&str> =
                spec.steps.value().iter().map(|step| step.id.as_str()).collect();
            steps.retain(|step_id, _| declared.contains(step_id.as_str()));
        }
        !steps.is_empty()
    });
}

/// What the instance phase decided before it changes any record.
///
/// Held separately from the application so a pass can stop between records and
/// resume the rest later: the decision is a pure function of the state and the
/// document, and re-deriving it on resume yields the same answer for every
/// record the pass has not visited yet.
struct InstanceGcPlan {
    /// Instances a live workflow can still reach.
    reachable: BTreeSet<DerivedHash>,
    /// Why the pass refused to decide, or `None` when it walked.
    abstention: Option<String>,
}

impl InstanceGcPlan {
    /// The counts known before any record is evicted.
    fn counts(&self, instance_count: usize) -> InstanceGcCounts {
        InstanceGcCounts {
            instances_removed: 0,
            reachable_instances: self.reachable.len(),
            superseded_instances: if self.abstention.is_none() {
                instance_count.saturating_sub(self.reachable.len())
            } else {
                0
            },
            abstention: self.abstention.clone(),
        }
    }
}

/// Decides the instance phase: prune seeds the document no longer declares,
/// then compute the reachability closure.
///
/// The instance phase is the only state work a background pass may do, and it
/// touches no bytes: evicting a record leaves its blobs alone, which is why a
/// pass that runs while the application is working cannot destroy the
/// application's work. Its decisions are:
///
/// 1. Seed pruning — an entry whose workflow the merged document no longer
///    declares is dropped, so a deleted workflow's instances become
///    unreachable.
/// 2. Closure — the seed keys, plus every instance that recorded, as an output,
///    a hash some reached instance names in `materialized_inputs`.
///
/// [`apply_instance_gc`] then refreshes every key in the closure and evicts an
/// instance outside it once its clock is past the TTL.
///
/// Two abstentions stop the walk from deciding more than it knows. A merged
/// document that declares no workflow is treated as unreadable rather than as
/// permission to sweep, and a declared workflow with no recorded seed makes the
/// pass refresh and evict nothing. Pruning waits until the pass is otherwise
/// proceeding, because a generated document can be legitimately incomplete for
/// one run.
///
/// Seed pruning is the one mutation here. It is idempotent, so a resumed pass
/// repeats it harmlessly, and it is skipped while abstaining: a seed for a
/// workflow or step the document does not declare is only evidence of
/// deletion when the document is otherwise describing the same world.
fn plan_instance_gc(state: &mut ConductorState, unified: &UnifiedNickelDocument) -> InstanceGcPlan {
    let unseeded: Vec<String> = unified
        .workflows
        .keys()
        .filter(|workflow| !state.step_instances.contains_key(*workflow))
        .cloned()
        .collect();

    let document_declares_nothing =
        unified.workflows.is_empty() && !state.tool_call_instances.is_empty();
    let unseeded_reason = if document_declares_nothing {
        Some("the merged document declares no workflow".to_string())
    } else if unseeded.is_empty() {
        None
    } else {
        Some(format!("workflow(s) without a recorded instance seed: {}", unseeded.join(", ")))
    };

    if let Some(reason) = unseeded_reason {
        tracing::info!(
            "conductor GC phase 1/3: {reason}, so this pass refreshes and evicts nothing"
        );
        // Even when abstaining, drop mappings that point to no instance record.
        prune_dangling_step_instances(state);
        return InstanceGcPlan { reachable: BTreeSet::new(), abstention: Some(reason) };
    }

    prune_seeds_for_removed_declarations(state, unified);
    let reachable = reachability_closure(state);
    tracing::info!(
        "conductor GC phase 1/3: instance pruning (reachable={}, superseded={})",
        reachable.len(),
        state.tool_call_instances.len().saturating_sub(reachable.len()),
    );
    InstanceGcPlan { reachable, abstention: None }
}

/// Applies one instance phase record at a time, stopping after a unit when
/// `stop` asks it to.
///
/// Returns the number of records evicted so far and, when it stopped, the key
/// of the last completed unit (the resume marker). The refresh and eviction
/// rules match [`ConductorState::run_conductor_gc`] exactly, including the
/// epoch they read: the pass's previous GC timestamp, not the clock at resume.
fn apply_instance_gc(
    state: &mut ConductorState,
    reachable: &BTreeSet<DerivedHash>,
    ttl_seconds: u64,
    after: Option<DerivedHash>,
    stop: &mut impl FnMut() -> bool,
) -> (usize, Option<DerivedHash>) {
    let ttl_nanos = ttl_seconds.saturating_mul(1_000_000_000);
    let epoch = state.conductor_gc_ran_at;
    let epoch_nanos = epoch.as_unix_nanos();
    let keys: Vec<DerivedHash> = state.tool_call_instances.keys().copied().collect();
    let mut removed = 0;
    for key in keys {
        if after.is_some_and(|after| key <= after) {
            continue;
        }
        if reachable.contains(&key) {
            if let Some(instance) = state.tool_call_instances.get_mut(&key) {
                instance.last_referenced_at_nk = epoch;
            }
        } else if state.tool_call_instances.get(&key).is_some_and(|instance| {
            instance.last_referenced_at_nk.as_unix_nanos().saturating_add(ttl_nanos) < epoch_nanos
        }) {
            state.tool_call_instances.remove(&key);
            removed += 1;
        }
        if stop() {
            return (removed, Some(key));
        }
    }
    (removed, None)
}

/// Closes the instance phase: prune dangling mappings, then advance the GC
/// epoch exactly once, the way a completed pass always has.
fn finish_instance_gc(state: &mut ConductorState) {
    prune_dangling_step_instances(state);
    state.conductor_gc_ran_at = Timestamp::now();
}

/// Drops `step_instances` mappings that point to no instance record, and the
/// workflow records left empty.
fn prune_dangling_step_instances(state: &mut ConductorState) {
    for steps in state.step_instances.values_mut() {
        steps.retain(|_, key| state.tool_call_instances.contains_key(key));
    }
    state.step_instances.retain(|_, steps| !steps.is_empty());
}

/// Whether a captured output recorded itself as not worth keeping.
///
/// v6 records retention as `saved_nk`.
fn output_is_unsaved(record: &CapturedOutput) -> bool {
    !record.saved_nk
}

/// Whether an instance's captured output is a root for this pass.
///
/// A saved output is always a root. An unsaved one is a root while its producer
/// can still be reached, and it is a root when `reachable` is `None`: an
/// abstained pass does not know which instances a live workflow reads, and the
/// doubt that stops it evicting records stops it reclaiming their bytes.
fn keeps_output(
    record: &CapturedOutput,
    instance_key: &DerivedHash,
    reachable: Option<&BTreeSet<DerivedHash>>,
) -> bool {
    if !output_is_unsaved(record) {
        return true;
    }
    reachable.is_none_or(|reached| reached.contains(instance_key))
}

/// Runs full conductor garbage collection: instance pruning, CAS orphan
/// deletion, and CAS maintenance.
///
/// Only the operator path runs this: `conductor gc`, and the
/// `Conductor::run_gc` facade method. The background maintenance loop runs
/// [`run_conductor_state_gc`] and hands CAS maintenance to the CAS store's own
/// loop after releasing the state gate.
/// Deleting orphans assumes every live byte is named by the root set, which is
/// built from the surviving instances' outputs, the merged document's
/// `external_data` keys, and its tool content hashes. An operator invoking
/// `conductor gc` adds the stronger assertion that nothing is in flight; the
/// maintenance loop relies on the document being complete, which
/// `NickelDocument::validate_external_data_invariant` enforces at load.
///
/// # Phases
///
/// 1. Instance pruning ([`plan_instance_gc`] then [`apply_instance_gc`]) —
///    evict the records the walk did not keep.
/// 2. Root-set / orphan reclamation — collect referenced CAS hashes from
///    surviving instances and the unified config, then delete orphans. An
///    instance's outputs are roots except the ones it recorded as unsaved, and
///    those are roots only while the instance is still reachable.
/// 3. CAS maintenance — delegate to [`run_cas_gc_sweep`] for constraint
///    pruning and WAL consumption.
///
/// Phase 2 runs on an abstained pass too. Its root set is the outputs of the
/// surviving instances, so an input blob whose producing instance is not in the
/// state at all — or was already evicted — is not in it and would be deleted
/// while a surviving consumer still names it. That is harmless only because a
/// cache hit replays the recorded outputs and never opens the inputs it lists:
/// the consumer's own bytes are roots, and its inputs are provenance. The claim
/// this phase can make is therefore about what re-execution needs, not about
/// what a record mentions. What it says about bytes no record mentions is what
/// the document declares: a byte an application supplies through a step input
/// has an `external_data` entry, which is a root, and a byte nothing declares is
/// an orphan by definition. An application that stages bytes before the document
/// declaring them exists is the one case where that definition costs it work:
/// the pass reclaims the staged bytes, and the next run imports them again.
///
/// # Errors
///
/// Returns [`ConductorError::Cas`] on any CAS operation failure.
pub(crate) async fn run_conductor_gc<C>(
    cas: &C,
    state: &mut ConductorState,
    unified: &UnifiedNickelDocument,
    ttl_seconds: u64,
) -> Result<ConductorGcReport, ConductorError>
where
    C: CasApi + CasMaintenanceApi,
{
    let report = run_conductor_state_gc_to_completion(cas, state, unified, ttl_seconds).await?;

    // ---- Phase 3: CAS maintenance (optimize + prune constraints) ----
    tracing::info!("conductor GC phase 3/3: CAS maintenance");
    let prune_report = run_cas_gc_sweep(cas).await?;

    Ok(ConductorGcReport {
        instances_removed: report.instances.instances_removed,
        reachable_instances: report.instances.reachable_instances,
        superseded_instances: report.instances.superseded_instances,
        classification: report
            .instances
            .abstention
            .map_or(GcClassification::Classified, |reason| GcClassification::Abstained { reason }),
        orphans_removed: report.orphans_removed,
        prune_report,
    })
}

/// What one state-only GC pass decided, as the two phases' outcomes.
#[derive(Debug, Clone)]
pub(crate) struct ConductorStateGcReport {
    /// Instance pruning counts.
    pub instances: InstanceGcCounts,
    /// Orphan CAS blobs deleted.
    pub orphans_removed: usize,
}

/// How a resumable state pass ended.
#[derive(Debug, Clone)]
pub(crate) enum StateGcOutcome {
    /// Both phases ran to the end.
    Completed(ConductorStateGcReport),
    /// The pass stopped at a safe boundary; `cursor` names the last unit done.
    Paused {
        /// Resume point for the next pass.
        cursor: MaintenanceCursor,
    },
}

/// Runs the state phases to completion for callers that never pause.
async fn run_conductor_state_gc_to_completion<C>(
    cas: &C,
    state: &mut ConductorState,
    unified: &UnifiedNickelDocument,
    ttl_seconds: u64,
) -> Result<ConductorStateGcReport, ConductorError>
where
    C: CasApi + CasMaintenanceApi,
{
    match run_conductor_state_gc(cas, state, unified, ttl_seconds, None, || false).await? {
        StateGcOutcome::Completed(report) => Ok(report),
        StateGcOutcome::Paused { .. } => Err(ConductorError::Internal(
            "conductor state GC paused although the caller never asked it to".to_string(),
        )),
    }
}

/// Runs conductor state GC (the instance phase and orphan reclamation) in
/// resumable work units.
///
/// This is everything a background pass may own. CAS maintenance is not here:
/// it belongs to the CAS store's own maintenance loop, which the caller wakes
/// after this returns and the state gate is released.
///
/// `resume` continues a pass that stopped at a safe boundary. The unit markers
/// are a lower bound: a record already refreshed or evicted is skipped, and an
/// already-deleted orphan is simply absent from the next listing. `stop` is
/// polled after each unit; when it returns `true`, the pass returns
/// [`StateGcOutcome::Paused`] with the cursor pointing at the last unit it
/// finished.
///
/// # Errors
///
/// Returns [`ConductorError::Cas`] when listing, deleting, or flushing fails.
pub(crate) async fn run_conductor_state_gc<C, F>(
    cas: &C,
    state: &mut ConductorState,
    unified: &UnifiedNickelDocument,
    ttl_seconds: u64,
    resume: Option<&MaintenanceCursor>,
    mut stop: F,
) -> Result<StateGcOutcome, ConductorError>
where
    C: CasApi + CasMaintenanceApi,
    F: FnMut() -> bool,
{
    let resume_phase = resume.map(|cursor| cursor.phase);
    let resume_after = resume.and_then(|cursor| cursor.after.as_deref());

    // ---- Phase 1: instance pruning ----
    let mut instances = InstanceGcCounts::default();
    if resume_phase != Some(MaintenancePhase::Orphans) {
        let plan = plan_instance_gc(state, unified);
        instances = plan.counts(state.tool_call_instances.len());
        if plan.abstention.is_none() {
            let after = resume_after.and_then(parse_instance_marker);
            let (removed, paused_after) =
                apply_instance_gc(state, &plan.reachable, ttl_seconds, after, &mut stop);
            instances.instances_removed = removed;
            if let Some(key) = paused_after {
                return Ok(StateGcOutcome::Paused {
                    cursor: MaintenanceCursor::new(MaintenancePhase::Instances, key.to_string()),
                });
            }
            finish_instance_gc(state);
        }
        // An abstained plan changed no record and left the epoch untouched.
    }

    // ---- Phase 2: Root-set collection + CAS orphan deletion ----
    tracing::info!("conductor GC phase 2/3: root-set collection and orphan reclamation");
    // A pass resumed straight into phase 2 no longer knows whether phase 1
    // abstained, and an abstained pass keeps every output. Keeping unsaved
    // outputs for one resumed pass costs only a later reclamation; the reverse
    // would delete bytes on a walk that never vouched for them.
    let keep_every_unsaved_output =
        instances.abstention.is_some() || resume_phase == Some(MaintenancePhase::Orphans);
    let root_set = conductor_root_set(state, unified, keep_every_unsaved_output);
    let all_hashes: BTreeSet<Hash> =
        cas.list_hashes().await.map_err(ConductorError::Cas)?.into_iter().collect();
    let orphans: Vec<Hash> = all_hashes.difference(&root_set).copied().collect();
    let after = if resume_phase == Some(MaintenancePhase::Orphans) {
        resume_after.and_then(parse_orphan_marker)
    } else {
        None
    };
    let mut orphans_removed = 0;
    for hash in orphans {
        if after.is_some_and(|after| hash <= after) {
            continue;
        }
        // CONDUCTOR GC: deleting orphan CAS blob {hash}
        cas.delete(hash).await.map_err(ConductorError::Cas)?;
        orphans_removed += 1;
        if stop() {
            // Flush the deletions already made so the next listing does not
            // show them again, even if the process exits now.
            cas.flush().await.map_err(ConductorError::Cas)?;
            return Ok(StateGcOutcome::Paused {
                cursor: MaintenanceCursor::new(MaintenancePhase::Orphans, hash.to_string()),
            });
        }
    }
    cas.flush().await.map_err(ConductorError::Cas)?;
    Ok(StateGcOutcome::Completed(ConductorStateGcReport { instances, orphans_removed }))
}

/// Root set of one orphan-reclamation pass: the bytes the application's
/// records and document name.
///
/// `keep_every_unsaved_output` is the abstention case: with no trustworthy
/// walk, every unsaved output stays a root.
fn conductor_root_set(
    state: &ConductorState,
    unified: &UnifiedNickelDocument,
    keep_every_unsaved_output: bool,
) -> BTreeSet<Hash> {
    let mut root_set: BTreeSet<Hash> = BTreeSet::new();

    // Hashes referenced by surviving tool-call instance outputs, minus the ones
    // the run recorded as unsaved whose producer nothing live can reach. The walk
    // is recomputed rather than carried out of phase 1 because phase 1 abstains
    // without computing one, and an abstention is exactly the case where this
    // pass must keep every output.
    let reachable = (!keep_every_unsaved_output).then(|| reachability_closure(state));
    for (instance_key, instance) in &state.tool_call_instances {
        for record in instance.outputs.values() {
            if let Some(hash) = record.hash_nk
                && keeps_output(record, instance_key, reachable.as_ref())
            {
                root_set.insert(hash);
            }
        }
    }

    // External-data policy keys are CAS hashes that must be preserved.
    root_set.extend(unified.external_data_policies.keys().copied());

    // Tool-content-map hashes referenced by the config.
    root_set.extend(unified.tool_content_hashes.iter().copied());
    root_set
}

/// Parses a persisted instance marker, ignoring a malformed one the way any
/// other corrupt cursor field is ignored.
fn parse_instance_marker(marker: &str) -> Option<DerivedHash> {
    match marker.parse() {
        Ok(hash) => Some(hash),
        Err(error) => {
            tracing::warn!(
                "ignoring conductor maintenance cursor instance marker {marker:?}: {error}"
            );
            None
        }
    }
}

/// Parses a persisted orphan marker, ignoring a malformed one.
fn parse_orphan_marker(marker: &str) -> Option<Hash> {
    match marker.parse() {
        Ok(hash) => Some(hash),
        Err(error) => {
            tracing::warn!(
                "ignoring conductor maintenance cursor orphan marker {marker:?}: {error}"
            );
            None
        }
    }
}

/// What one instance-only pass decided.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct InstanceGcCounts {
    /// Records evicted because their grace period had expired.
    pub instances_removed: usize,
    /// Records the walk kept, whose clocks this pass refreshed.
    pub reachable_instances: usize,
    /// Records the walk did not reach, whether or not they were old enough to
    /// evict.
    pub superseded_instances: usize,
    /// Why the pass refused to decide, or `None` when it walked.
    ///
    /// The reason travels with the counts rather than only into a log line,
    /// because the caller that prints the pass result needs to say what the
    /// pass could not vouch for. An abstained pass classifies nothing, so the
    /// counts above stay zero and the caller must not read their absence as
    /// "nothing is reachable": no instance may lose its bytes on the strength
    /// of a walk the pass declined to use.
    pub abstention: Option<String>,
}

/// Runs full CAS maintenance: optimize, prune constraints.
///
/// Does not touch instance GC or orphan reclamation; callers run
/// `run_conductor_gc` for the full cycle.
///
/// # Errors
///
/// Returns [`ConductorError::Cas`] when any maintenance operation fails.
pub async fn run_cas_gc_sweep<C>(cas: &C) -> Result<PruneReport, ConductorError>
where
    C: CasApi + CasMaintenanceApi,
{
    tracing::info!("CAS GC phase 1/2: run_maintenance_cycle");
    cas.run_maintenance_cycle().await.map_err(ConductorError::Cas)?;
    tracing::info!("CAS GC phase 2/2: prune_constraints");
    let report = cas.prune_constraints().await.map_err(ConductorError::Cas)?;
    tracing::info!(
        "CAS GC phase 2/2: complete (targets={}, bases={})",
        report.targets_removed,
        report.bases_removed,
    );
    Ok(report)
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use mediapm_cas::{CasApi, InMemoryCas};
    use mediapm_utils::Timestamp;

    use super::*;
    use crate::config::{ConductorRuntimeConfig, SaveMode, WorkflowSpec};
    use std::ops::{Deref, DerefMut};

    use crate::state::{CapturedOutput, ToolCallInstance};

    /// A grace period longer than any test run, so no record is evicted and the
    /// root set alone decides which bytes survive.
    const A_GRACE_PERIOD_THAT_OUTLASTS_THE_TEST: u64 = 86_400;

    /// Wraps a test instance key in the unkeyed digest the state now stores.
    fn dk(hash: Hash) -> DerivedHash {
        DerivedHash::Unkeyed(hash)
    }

    /// One instance with the given inputs and outputs, keyed by `b"instance-{n}"`.
    ///
    /// Inputs are recorded under `in-{i}` and outputs under `out-{i}`, which is
    /// all the reachability walk reads: names are the step's business, hashes
    /// are the graph's.
    fn instance(label: &str, inputs: &[Hash], outputs: &[Hash]) -> FixtureInstance {
        FixtureInstance {
            key: Hash::from_content(label.as_bytes()),
            instance: recorded_instance(inputs, outputs),
        }
    }

    /// One fixture instance with the key it is filed under.
    ///
    /// Held as a pair because the record no longer carries its own key: the map
    /// key is the identity, so a fixture has to state it beside the record the
    /// way the store does. Deref keeps the tests reading fields off the record
    /// itself.
    struct FixtureInstance {
        /// The key the instance is filed under.
        key: Hash,
        /// The record itself.
        instance: ToolCallInstance,
    }

    impl Deref for FixtureInstance {
        type Target = ToolCallInstance;

        fn deref(&self) -> &Self::Target {
            &self.instance
        }
    }

    impl DerefMut for FixtureInstance {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.instance
        }
    }

    /// The record half of a fixture instance: inputs under `in-{i}`, outputs
    /// under `out-{i}`.
    fn recorded_instance(inputs: &[Hash], outputs: &[Hash]) -> ToolCallInstance {
        ToolCallInstance {
            key_version: 8,
            attempted_key_version_nk: 8,
            tool_call_id: "echo@v1".to_string(),
            command_args: Vec::new(),
            env_vars_ck: BTreeMap::new(),
            materialized_inputs: inputs
                .iter()
                .enumerate()
                .map(|(index, hash)| (format!("in-{index}"), *hash))
                .collect(),
            outputs: outputs
                .iter()
                .enumerate()
                .map(|(index, hash)| {
                    (
                        format!("out-{index}"),
                        CapturedOutput {
                            capture: format!("file:out-{index}"),
                            hash_nk: Some(*hash),
                            saved_nk: true,
                        },
                    )
                })
                .collect(),
            impure_nk: false,
            invalidated_at_nk: None,
            executed_at_nk: Timestamp::default(),
            last_referenced_at_nk: Timestamp::from_unix_nanos(0),
            step_ids_nk: BTreeSet::new(),
        }
    }

    /// A state holding `instances` with every `last_referenced_at` at the Unix
    /// epoch, so a zero-second TTL puts all of them past their grace period.
    fn state_with(
        instances: Vec<FixtureInstance>,
        seeds: BTreeMap<String, BTreeSet<Hash>>,
    ) -> ConductorState {
        let mut state = ConductorState::new_empty();
        state.tool_call_instances =
            instances.into_iter().map(|fixture| (dk(fixture.key), fixture.instance)).collect();
        state.conductor_gc_ran_at = Timestamp::now();
        state.step_instances = seeds
            .into_iter()
            .map(|(wf, keys)| {
                (
                    wf,
                    keys.into_iter()
                        .enumerate()
                        .map(|(i, k)| (format!("step-{i}"), dk(k)))
                        .collect::<BTreeMap<_, _>>(),
                )
            })
            .collect();
        state
    }

    /// `recorded` with every output recording `mode` as the retention fact it
    /// ran under, which is what the root set reads in v6.
    fn instance_saving(recorded: FixtureInstance, mode: SaveMode) -> FixtureInstance {
        let mut saved = recorded;
        for output in saved.instance.outputs.values_mut() {
            output.saved_nk = !matches!(mode, SaveMode::False);
        }
        saved
    }

    /// Stamps every recorded instance's last reference at the present, so a pass
    /// inside the grace period evicts none of them.
    ///
    /// The eviction branch reads the epoch as "never referenced", which is what
    /// [`state_with`] installs, so a test that wants a record to survive the walk
    /// has to say when it was last read.
    fn keep_records_within_their_grace_period(state: &mut ConductorState) {
        let now = Timestamp::now();
        for instance in state.tool_call_instances.values_mut() {
            instance.last_referenced_at_nk = now;
        }
    }

    /// A merged document declaring exactly the given workflow names.
    fn unified_with(workflow_names: &[&str]) -> UnifiedNickelDocument {
        UnifiedNickelDocument {
            tools: BTreeMap::new(),
            workflows: workflow_names
                .iter()
                .map(|name| ((*name).to_string(), WorkflowSpec::default()))
                .collect(),
            tool_content_hashes: BTreeSet::new(),
            external_data_policies: BTreeMap::new(),
            runtime: ConductorRuntimeConfig::default(),
        }
    }

    /// A document that declares no workflow is treated as unreadable, not as
    /// authorisation to sweep.
    ///
    /// Config discovery skips missing files on purpose and an empty merge is
    /// legal, so an empty workflow map is what a checkout with its config moved
    /// away looks like. The empty seed set that follows would have made the
    /// closure empty, and an empty closure evicts every instance past TTL — the
    /// wipe this rule exists to prevent.
    #[tokio::test]
    async fn a_document_that_declares_no_workflow_evicts_nothing() {
        let cas = InMemoryCas::new();
        let orphan = Hash::from_content(b"orphan");
        let mut state = state_with(vec![instance("orphan", &[], &[])], BTreeMap::new());

        run_conductor_gc(&cas, &mut state, &unified_with(&[]), 0).await.expect("gc");

        assert!(
            state.tool_call_instances.contains_key(&dk(orphan)),
            "an empty document must abstain, not sweep the store",
        );
    }

    /// A pass that declined to walk is a different outcome from a pass that
    /// walked an empty library, and the report has to say which happened.
    ///
    /// The walk's counts are zero in both cases, so the counts cannot carry the
    /// distinction on their own. An operator who reads zero as "nothing is
    /// reachable" believes the pass kept less than it did, and the empty-library
    /// side has to be asserted too: an empty library is the one case where the
    /// zero counts are the whole truth rather than a redaction.
    #[tokio::test]
    async fn an_abstained_pass_reports_a_different_outcome_than_an_empty_library() {
        let mut abstaining_state = state_with(vec![instance("orphan", &[], &[])], BTreeMap::new());
        let abstained = run_conductor_gc(
            &InMemoryCas::new(),
            &mut abstaining_state,
            &unified_with(&["declared"]),
            0,
        )
        .await
        .expect("gc");

        let mut empty_state =
            state_with(Vec::new(), BTreeMap::from([("declared".to_string(), BTreeSet::new())]));
        let emptied = run_conductor_gc(
            &InMemoryCas::new(),
            &mut empty_state,
            &unified_with(&["declared"]),
            0,
        )
        .await
        .expect("gc");

        let GcClassification::Abstained { reason } = &abstained.classification else {
            panic!("an unseeded workflow must abstain, got {:?}", abstained.classification);
        };
        assert!(
            reason.contains("declared"),
            "the reason must name the workflow with no seed, got {reason:?}",
        );

        assert_eq!(
            emptied.classification,
            GcClassification::Classified,
            "a walk over an empty library judged an empty library",
        );
        assert_eq!(
            emptied.reachable_instances, 0,
            "there was nothing to reach, and the walk says so",
        );
        assert_eq!(emptied.superseded_instances, 0, "an empty library supersedes nothing");
        assert_eq!(emptied.instances_removed, 0, "and evicts nothing");
        assert_eq!(emptied.orphans_removed, 0, "and reclaims no orphan blob");
    }

    /// An abstained report carries the reason, not only the refusal.
    ///
    /// The reason is what an operator acts on: a workflow with no recorded seed
    /// means a workflow that never ran, while an empty workflow map means a
    /// config discovery that found nothing. The two need different fixes.
    #[tokio::test]
    async fn an_abstained_report_names_what_it_could_not_vouch_for() {
        let mut state = state_with(vec![instance("orphan", &[], &[])], BTreeMap::new());

        let report =
            run_conductor_gc(&InMemoryCas::new(), &mut state, &unified_with(&["declared"]), 0)
                .await
                .expect("gc");

        let GcClassification::Abstained { reason } = &report.classification else {
            panic!("an unseeded workflow must abstain, got {:?}", report.classification);
        };
        assert!(
            reason.contains("declared"),
            "the reason must name the workflow with no seed, got {reason:?}",
        );
    }

    /// An empty workflow map and a missing seed are refusals with different
    /// reasons, so one message cannot serve both.
    #[tokio::test]
    async fn an_empty_workflow_map_abstains_for_its_own_reason() {
        let mut state = state_with(vec![instance("orphan", &[], &[])], BTreeMap::new());

        let report = run_conductor_gc(&InMemoryCas::new(), &mut state, &unified_with(&[]), 0)
            .await
            .expect("gc");

        let GcClassification::Abstained { reason } = &report.classification else {
            panic!("an empty workflow map must abstain, got {:?}", report.classification);
        };
        assert!(
            reason.contains("declares no workflow"),
            "the reason must name the missing document, got {reason:?}",
        );
    }

    /// A pass that walked a library and reached nothing is classified, not
    /// abstained, and the counts say which of the two classified shapes it is.
    ///
    /// Zero reachable instances with a superseded count above zero means the
    /// walk ran and the closure missed every record. A pass over an empty
    /// library also reports zero reachable, with nothing to supersede.
    #[tokio::test]
    async fn a_walk_that_reaches_nothing_is_classified_rather_than_abstained() {
        let seeded = Hash::from_content(b"seeded");
        let mut state = state_with(
            vec![instance("orphan", &[], &[seeded])],
            BTreeMap::from([("declared".to_string(), BTreeSet::from([seeded]))]),
        );
        keep_records_within_their_grace_period(&mut state);

        let report =
            run_conductor_gc(&InMemoryCas::new(), &mut state, &unified_with(&["declared"]), 0)
                .await
                .expect("gc");

        assert_eq!(
            report.classification,
            GcClassification::Classified,
            "the walk ran, so no refusal happened",
        );
        assert_eq!(report.reachable_instances, 0, "the seed names a hash, not the record");
        assert_eq!(report.superseded_instances, 1, "the record is outside the closure");
        assert_eq!(report.instances_removed, 0, "and inside its grace period");
    }

    /// An abstaining pass prunes no seed.
    ///
    /// The document can be legitimately incomplete for one run — a generated
    /// document is rewritten each sync — so a missing workflow is only evidence
    /// of deletion once the pass is otherwise describing the same world.
    #[tokio::test]
    async fn an_abstaining_pass_keeps_seeds_it_cannot_vouch_for() {
        let cas = InMemoryCas::new();
        let seeded = Hash::from_content(b"seeded");
        let kept = instance("kept", &[], &[seeded]);
        let kept_key = kept.key;
        let mut state = state_with(
            vec![kept],
            // This seed points at a live instance record; the pass must not
            // drop it merely because the document is not something it can vouch
            // for (workflow-level seed pruning is gated on non-abstention).
            BTreeMap::from([("removed".to_string(), BTreeSet::from([kept_key]))]),
        );

        // "declared" has no seed, so this pass abstains.
        run_conductor_gc(&cas, &mut state, &unified_with(&["declared"]), 0).await.expect("gc");

        assert!(
            state.step_instances.contains_key("removed"),
            "an abstaining pass must not prune a seed it cannot replace",
        );
        assert!(state.tool_call_instances.contains_key(&dk(kept_key)), "and evicts nothing either");
    }

    /// Two instances that consume each other's outputs terminate.
    ///
    /// The walk guards on membership before pushing, so a cycle closes instead
    /// of spinning; this pins the guard against a future "always push the
    /// producers" rewrite.
    #[test]
    fn a_hash_cycle_terminates() {
        let first_output = Hash::from_content(b"first");
        let second_output = Hash::from_content(b"second");
        let state = state_with(
            vec![
                instance("first", &[second_output], &[first_output]),
                instance("second", &[first_output], &[second_output]),
            ],
            BTreeMap::from([("loop".to_string(), BTreeSet::from([Hash::from_content(b"first")]))]),
        );

        let reached = reachability_closure(&state);

        assert_eq!(
            reached,
            BTreeSet::from([dk(Hash::from_content(b"first")), dk(Hash::from_content(b"second"))]),
            "both members of the cycle are reachable and the walk stops",
        );
    }

    /// A producer stays alive while a live consumer's inputs name its blob.
    ///
    /// The user-level guarantee: garbage collection never removes the bytes a
    /// workflow still reads. The producer is absent from the seed — only the
    /// consumer ran and was recorded — so its survival proves the edge, not a
    /// seed entry.
    #[tokio::test]
    async fn a_producer_stays_reachable_while_a_live_consumer_lists_its_blob() {
        let cas = InMemoryCas::new();
        let blob = cas.put(bytes::Bytes::from_static(b"producer payload")).await.expect("put");
        let producer = instance("producer", &[], &[blob]);
        let consumer = instance("consumer", &[blob], &[]);
        let producer_key = producer.key;
        let consumer_key = consumer.key;
        let mut state = state_with(
            vec![producer, consumer],
            BTreeMap::from([("default".to_string(), BTreeSet::from([consumer_key]))]),
        );
        let unified = unified_with(&["default"]);

        let report = run_conductor_gc(&cas, &mut state, &unified, 0).await.expect("gc");

        assert!(
            state.tool_call_instances.contains_key(&dk(producer_key)),
            "the consumer lists the producer's blob, so the producer is reachable"
        );
        assert_eq!(report.reachable_instances, 2, "both ends of the edge are in the closure");
        assert_eq!(report.superseded_instances, 0, "nothing is outside the closure");
        assert_eq!(report.instances_removed, 0, "a reachable chain is never evicted");
    }

    /// The edge disappears when the consumer re-runs onto different inputs.
    ///
    /// The user-level guarantee: grace starts when the last reader moves on,
    /// not when the producer stops running. Both passes are asserted so the
    /// test cannot pass by evicting everything: the first keeps the producer,
    /// the second evicts it and reclaims its blob.
    #[tokio::test]
    async fn a_producer_becomes_unreachable_once_the_consumer_moves_on() {
        let cas = InMemoryCas::new();
        let blob = cas.put(bytes::Bytes::from_static(b"producer payload")).await.expect("put");
        let producer = instance("producer", &[], &[blob]);
        let consumer = instance("consumer", &[blob], &[]);
        let producer_key = producer.key;
        let consumer_key = consumer.key;
        let mut state = state_with(
            vec![producer, consumer],
            BTreeMap::from([("default".to_string(), BTreeSet::from([consumer_key]))]),
        );
        let unified = unified_with(&["default"]);

        run_conductor_gc(&cas, &mut state, &unified, 0).await.expect("first gc");
        assert!(
            state.tool_call_instances.contains_key(&dk(producer_key)),
            "the first pass must keep the producer, or the second proves nothing"
        );

        let moved_on = cas.put(bytes::Bytes::from_static(b"new inputs")).await.expect("put");
        state
            .tool_call_instances
            .get_mut(&dk(consumer_key))
            .expect("consumer")
            .materialized_inputs
            .insert("in-0".to_string(), moved_on);

        let report = run_conductor_gc(&cas, &mut state, &unified, 0).await.expect("second gc");

        assert!(
            !state.tool_call_instances.contains_key(&dk(producer_key)),
            "nothing reads the producer's blob any more, so it ages out"
        );
        assert_eq!(report.superseded_instances, 1, "the walk classifies it as superseded");
        assert_eq!(report.instances_removed, 1, "past a zero-second grace, superseded means gone");
        assert!(
            cas.get(blob).await.is_err(),
            "the blob is reclaimed once no surviving record names it"
        );
        assert!(
            state.tool_call_instances.contains_key(&dk(consumer_key)),
            "the live consumer itself is seeded and stays"
        );
    }

    /// A workflow declared but never run makes the pass abstain.
    ///
    /// The user-level guarantee: the mistake is "kept too long", never "deleted
    /// in use". A closure computed from an absent seed is empty, and an empty
    /// closure past its grace period would empty the store.
    #[tokio::test]
    async fn a_workflow_without_a_seed_evicts_nothing() {
        let cas = InMemoryCas::new();
        let orphan_of_opportunity = instance("unseeded", &[], &[]);
        let instance_key = orphan_of_opportunity.key;
        let mut state = state_with(vec![orphan_of_opportunity], BTreeMap::new());
        let unified = unified_with(&["default"]);

        let report = run_conductor_gc(&cas, &mut state, &unified, 0).await.expect("gc");

        assert!(
            state.tool_call_instances.contains_key(&dk(instance_key)),
            "a workflow with no seed protects every recorded instance"
        );
        assert_eq!(report.instances_removed, 0, "an abstaining pass removes nothing");
        assert_eq!(report.reachable_instances, 0, "an abstaining pass classifies nothing");
        assert_eq!(report.superseded_instances, 0, "an abstaining pass classifies nothing");
    }

    /// An invalidated instance that a live workflow still reads keeps its bytes.
    ///
    /// The user-level guarantee: invalidation asks for a re-execution, it does
    /// not delete library content. The marker is cleared only by the run that
    /// replaces the bytes, so the record and its blobs must outlive the marker.
    #[tokio::test]
    async fn a_reachable_marked_instance_is_not_evicted() {
        let cas = InMemoryCas::new();
        let blob = cas.put(bytes::Bytes::from_static(b"marked payload")).await.expect("put");
        let mut producer = instance("producer", &[], &[blob]);
        producer.invalidated_at_nk = Some(Timestamp::now());
        let producer_key = producer.key;
        let consumer = instance("consumer", &[blob], &[]);
        let consumer_key = consumer.key;
        let mut state = state_with(
            vec![producer, consumer],
            BTreeMap::from([("default".to_string(), BTreeSet::from([consumer_key]))]),
        );
        let unified = unified_with(&["default"]);

        let report = run_conductor_gc(&cas, &mut state, &unified, 0).await.expect("gc");

        assert!(
            state.tool_call_instances.contains_key(&dk(producer_key)),
            "closure membership outranks the invalidation marker"
        );
        assert!(
            state
                .tool_call_instances
                .get(&dk(producer_key))
                .expect("producer")
                .invalidated_at_nk
                .is_some(),
            "GC must not clear the marker; only a re-execution does that"
        );
        assert_eq!(report.reachable_instances, 2, "the marked producer is inside the closure");
        assert!(cas.get(blob).await.is_ok(), "its blob survives with it");
    }

    /// A seed for a workflow the document no longer declares is dropped.
    ///
    /// The user-level guarantee: deleting a workflow does not pin its instances
    /// forever. Their entry goes, they become unreachable, and the ordinary
    /// grace period takes over.
    #[tokio::test]
    async fn a_seed_for_a_removed_workflow_is_pruned_and_its_instances_age_out() {
        let cas = InMemoryCas::new();
        let abandoned = instance("abandoned", &[], &[]);
        let abandoned_key = abandoned.key;
        let mut state = state_with(
            vec![abandoned],
            BTreeMap::from([
                ("default".to_string(), BTreeSet::new()),
                ("gone".to_string(), BTreeSet::from([abandoned_key])),
            ]),
        );
        let unified = unified_with(&["default"]);

        let report = run_conductor_gc(&cas, &mut state, &unified, 0).await.expect("gc");

        assert!(
            !state.step_instances.contains_key("gone"),
            "a workflow the document no longer declares must not keep its seed"
        );
        assert!(
            !state.tool_call_instances.contains_key(&dk(abandoned_key)),
            "with the seed gone the instance is unreachable and ages out"
        );
        assert_eq!(report.instances_removed, 1, "the abandoned instance is the one removed");
    }

    /// An output the run recorded as unsaved stops rooting once its producer is
    /// superseded.
    ///
    /// The user-level guarantee: saving has consequences. The record outlives the
    /// bytes, because the grace period is about the record, so the assertion that
    /// the record is still present is what keeps this from passing by eviction.
    #[tokio::test]
    async fn an_unsaved_output_of_a_superseded_instance_is_reclaimed() {
        let cas = InMemoryCas::new();
        let blob = cas.put(bytes::Bytes::from_static(b"intermediate payload")).await.expect("put");
        let producer = instance_saving(instance("producer", &[], &[blob]), SaveMode::False);
        let producer_key = producer.key;
        let mut state =
            state_with(vec![producer], BTreeMap::from([("default".to_string(), BTreeSet::new())]));
        keep_records_within_their_grace_period(&mut state);

        let report = run_conductor_gc(
            &cas,
            &mut state,
            &unified_with(&["default"]),
            A_GRACE_PERIOD_THAT_OUTLASTS_THE_TEST,
        )
        .await
        .expect("gc");

        assert!(
            state.tool_call_instances.contains_key(&dk(producer_key)),
            "the grace period is about the record, so the record stays while its bytes go"
        );
        assert!(
            cas.get(blob).await.is_err(),
            "an unsaved output is not a root once its producer is outside the closure"
        );
        assert_eq!(report.orphans_removed, 1, "the only unreachable blob is the unsaved output");
    }

    /// An unsaved output stays rooted while its producer is reachable.
    ///
    /// The user-level guarantee: a pass landing between one step's capture and the
    /// next step's read must not delete the bytes the consumer is about to open.
    #[tokio::test]
    async fn an_unsaved_output_of_a_reachable_instance_survives_the_pass() {
        let cas = InMemoryCas::new();
        let blob = cas.put(bytes::Bytes::from_static(b"intermediate payload")).await.expect("put");
        let producer = instance_saving(instance("producer", &[], &[blob]), SaveMode::False);
        let producer_key = producer.key;
        let mut state = state_with(
            vec![producer],
            BTreeMap::from([("default".to_string(), BTreeSet::from([producer_key]))]),
        );
        keep_records_within_their_grace_period(&mut state);

        let report = run_conductor_gc(
            &cas,
            &mut state,
            &unified_with(&["default"]),
            A_GRACE_PERIOD_THAT_OUTLASTS_THE_TEST,
        )
        .await
        .expect("gc");

        assert!(
            cas.get(blob).await.is_ok(),
            "a reachable producer's unsaved output is still being read by the run in flight"
        );
        assert_eq!(report.orphans_removed, 0, "nothing is reclaimable while the producer is live");
    }

    /// An unsaved output survives while a live consumer's inputs name it.
    ///
    /// The user-level guarantee: the mid-run guard follows the graph, not the seed.
    /// A producer that is not itself seeded is still reached through the consumer
    /// that lists its blob, so the bytes a running workflow is about to read outlive
    /// the pass even though the run recorded them as unsaved.
    #[tokio::test]
    async fn an_unsaved_output_a_live_consumer_reads_survives_the_pass() {
        let cas = InMemoryCas::new();
        let blob = cas.put(bytes::Bytes::from_static(b"intermediate payload")).await.expect("put");
        let producer = instance_saving(instance("producer", &[], &[blob]), SaveMode::False);
        let consumer = instance("consumer", &[blob], &[]);
        let consumer_key = consumer.key;
        let mut state = state_with(
            vec![producer, consumer],
            BTreeMap::from([("default".to_string(), BTreeSet::from([consumer_key]))]),
        );
        keep_records_within_their_grace_period(&mut state);

        run_conductor_gc(
            &cas,
            &mut state,
            &unified_with(&["default"]),
            A_GRACE_PERIOD_THAT_OUTLASTS_THE_TEST,
        )
        .await
        .expect("gc");

        assert!(
            cas.get(blob).await.is_ok(),
            "the live consumer lists the blob, so its producer is reachable and the bytes stay"
        );
    }

    /// Retention reads the record, so a `save`-only config change cannot revoke
    /// bytes the run recorded as kept.
    ///
    /// The user-level guarantee: what the document says now does not decide what a
    /// past run promised. `same_capture_identity` excludes `save`, so a step that
    /// now declares `false` still hits the instance that ran under `true`, and that
    /// instance's record is what this pass reads. Both kept modes are asserted so
    /// the test cannot pass by treating every spec as saved.
    #[tokio::test]
    async fn a_save_only_change_does_not_retroactively_change_retention() {
        let cas = InMemoryCas::new();
        let saved = cas.put(bytes::Bytes::from_static(b"saved payload")).await.expect("put");
        let full = cas.put(bytes::Bytes::from_static(b"full payload")).await.expect("put");
        let producer = instance("producer", &[], &[saved, full]);
        let mut producer = instance_saving(producer, SaveMode::True);
        producer.outputs.get_mut("out-1").expect("second output").saved_nk = true;
        let mut state =
            state_with(vec![producer], BTreeMap::from([("default".to_string(), BTreeSet::new())]));
        keep_records_within_their_grace_period(&mut state);

        run_conductor_gc(
            &cas,
            &mut state,
            &unified_with(&["default"]),
            A_GRACE_PERIOD_THAT_OUTLASTS_THE_TEST,
        )
        .await
        .expect("gc");

        assert!(cas.get(saved).await.is_ok(), "a recorded `true` output stays a root");
        assert!(cas.get(full).await.is_ok(), "a recorded `full` output stays a root");
    }

    /// A record too old to carry a capture spec still roots its output.
    ///
    /// The user-level guarantee: a missing spec is not evidence of unsavedness, so
    /// upgrading a state file must not turn its outputs into orphans.
    #[tokio::test]
    async fn a_record_without_a_capture_spec_still_roots_its_output() {
        let cas = InMemoryCas::new();
        let blob = cas.put(bytes::Bytes::from_static(b"legacy payload")).await.expect("put");
        let producer = instance("producer", &[], &[blob]);
        let mut state =
            state_with(vec![producer], BTreeMap::from([("default".to_string(), BTreeSet::new())]));
        keep_records_within_their_grace_period(&mut state);

        run_conductor_gc(
            &cas,
            &mut state,
            &unified_with(&["default"]),
            A_GRACE_PERIOD_THAT_OUTLASTS_THE_TEST,
        )
        .await
        .expect("gc");

        assert!(
            cas.get(blob).await.is_ok(),
            "a record with no capture spec roots by default, because it cannot say otherwise"
        );
    }

    /// An abstained pass keeps an unsaved output rooted.
    ///
    /// The user-level guarantee: a pass that cannot tell which instances are live
    /// must not act on its doubt. The document declares a workflow that recorded
    /// no seed, so the closure says nothing about the producer, and reclaiming its
    /// bytes on that basis would be the same mistake as evicting its record.
    #[tokio::test]
    async fn an_abstaining_pass_keeps_an_unsaved_output_rooted() {
        let cas = InMemoryCas::new();
        let blob = cas.put(bytes::Bytes::from_static(b"intermediate payload")).await.expect("put");
        let producer = instance_saving(instance("producer", &[], &[blob]), SaveMode::False);
        let mut state = state_with(vec![producer], BTreeMap::new());
        keep_records_within_their_grace_period(&mut state);

        let report = run_conductor_gc(
            &cas,
            &mut state,
            &unified_with(&["default"]),
            A_GRACE_PERIOD_THAT_OUTLASTS_THE_TEST,
        )
        .await
        .expect("gc");

        assert!(
            cas.get(blob).await.is_ok(),
            "an abstained pass does not know the producer is disposable, so it keeps its bytes"
        );
        assert_eq!(report.orphans_removed, 0, "an abstained pass reclaims nothing");
    }

    fn unified_with_workflow_steps(name: &str, step_ids: &[&str]) -> UnifiedNickelDocument {
        use crate::config::WorkflowStepSpec;
        UnifiedNickelDocument {
            tools: BTreeMap::new(),
            workflows: BTreeMap::from([(
                name.to_string(),
                WorkflowSpec {
                    name: name.to_string(),
                    display_name: mediapm_utils::value::Resolved::Explicit(None),
                    description: mediapm_utils::value::Resolved::Explicit(None),
                    steps: mediapm_utils::value::Resolved::Explicit(
                        step_ids
                            .iter()
                            .map(|id| WorkflowStepSpec {
                                id: (*id).to_string(),
                                tool: "echo".to_string(),
                                inputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                                outputs: mediapm_utils::value::Resolved::Explicit(BTreeMap::new()),
                                runtime: mediapm_utils::value::Resolved::Explicit(Some(
                                    crate::config::StepRuntime {
                                        max_retries: mediapm_utils::value::Resolved::Explicit(
                                            Some(0),
                                        ),
                                    },
                                )),
                                depends_on: mediapm_utils::value::Resolved::Explicit(Vec::new()),
                            })
                            .collect(),
                    ),
                },
            )]),
            tool_content_hashes: BTreeSet::new(),
            external_data_policies: BTreeMap::new(),
            runtime: ConductorRuntimeConfig::default(),
        }
    }

    /// The seed is the union of `step_instances` values (restricted to stored مارچ
    /// instances), so a reachability closure starts from every mapped step.
    #[test]
    fn seed_is_the_union_of_step_instances() {
        let a = instance("a", &[], &[]);
        let b = instance("b", &[], &[]);
        let a_key = a.key;
        let b_key = b.key;
        let state = state_with(
            vec![a, b],
            BTreeMap::from([("wf".to_string(), BTreeSet::from([a_key, b_key]))]),
        );

        let reached = reachability_closure(&state);
        assert!(reached.contains(&dk(a_key)));
        assert!(reached.contains(&dk(b_key)));
        assert_eq!(reached.len(), 2);
    }

    /// A removed step's `step_instances` entry is pruned on a non-abstaining
    /// pass when the merged document no longer declares that step.
    #[tokio::test]
    async fn a_removed_steps_entry_is_pruned() {
        let cas = InMemoryCas::new();
        let kept = instance("kept", &[], &[]);
        let gone = instance("gone", &[], &[]);
        let kept_key = kept.key;
        let gone_key = gone.key;
        let mut state = state_with(
            vec![kept, gone],
            BTreeMap::from([("wf".to_string(), BTreeSet::from([kept_key, gone_key]))]),
        );
        // Give the instances named step ids matching what the helper builds.
        // state_with assigns step-0, step-1 by insertion order of the set
        // (BTreeSet sorted by hash), so override explicitly for determinism.
        state.step_instances.insert(
            "wf".to_string(),
            BTreeMap::from([
                ("keep".to_string(), dk(kept_key)),
                ("gone".to_string(), dk(gone_key)),
            ]),
        );
        keep_records_within_their_grace_period(&mut state);

        run_conductor_gc(
            &cas,
            &mut state,
            &unified_with_workflow_steps("wf", &["keep"]),
            A_GRACE_PERIOD_THAT_OUTLASTS_THE_TEST,
        )
        .await
        .expect("gc");

        let steps = state.step_instances.get("wf").expect("workflow remains declared");
        assert!(steps.contains_key("keep"), "declared step entry must remain");
        assert!(!steps.contains_key("gone"), "removed step's entry must be pruned");
    }

    /// Dangling `step_instances` mappings are pruned even on an abstaining pass,
    /// because they do not name any live instance record.
    #[tokio::test]
    async fn dangling_step_instances_are_pruned_on_abstention() {
        let cas = InMemoryCas::new();
        let kept = instance("kept", &[], &[]);
        let kept_key = kept.key;
        let dangling_key = Hash::from_content(b"no-such-instance");
        let mut state = state_with(vec![kept], BTreeMap::new());
        // "removed" workflow seed points to a live instance (kept from
        // workflow-seed pruning) and to a dangling key; abstention must keep the
        // workflow seed but drop the dangling mapping.
        state.step_instances.insert(
            "removed".to_string(),
            BTreeMap::from([
                ("live".to_string(), dk(kept_key)),
                ("dangling".to_string(), dk(dangling_key)),
            ]),
        );

        run_conductor_gc(&cas, &mut state, &unified_with(&["declared"]), 0).await.expect("gc");

        let steps = state.step_instances.get("removed").expect("workflow seed kept on abstention");
        assert!(steps.contains_key("live"), "live mapping must remain");
        assert!(!steps.contains_key("dangling"), "dangling mapping must be pruned");
    }

    /// A pass stops inside the instance phase and resumes after the last unit
    /// it finished, rather than repeating the phase.
    #[tokio::test]
    async fn a_pass_pauses_mid_instance_phase_and_resumes_after_the_marker() {
        let cas = InMemoryCas::new();
        let fixtures: Vec<FixtureInstance> =
            (0..4).map(|index| instance(&format!("instance-{index}"), &[], &[])).collect();
        let keys: BTreeSet<Hash> = fixtures.iter().map(|fixture| fixture.key).collect();
        let mut state = state_with(fixtures, BTreeMap::from([("wf".to_string(), keys)]));
        keep_records_within_their_grace_period(&mut state);
        let epoch_before = state.conductor_gc_ran_at;
        let ordered: Vec<DerivedHash> = state.tool_call_instances.keys().copied().collect();

        let mut units = 0;
        let outcome = run_conductor_state_gc(
            &cas,
            &mut state,
            &unified_with(&["wf"]),
            A_GRACE_PERIOD_THAT_OUTLASTS_THE_TEST,
            None,
            || {
                units += 1;
                units == 2
            },
        )
        .await
        .expect("pass");

        let StateGcOutcome::Paused { cursor } = outcome else {
            panic!("the pass must pause after the second unit, got {outcome:?}");
        };
        assert_eq!(cursor.phase, MaintenancePhase::Instances);
        assert_eq!(
            cursor.after.as_deref(),
            Some(ordered[1].to_string().as_str()),
            "the cursor names the last completed unit"
        );
        assert_eq!(
            state.conductor_gc_ran_at, epoch_before,
            "a paused pass must not advance the GC epoch, or it would claim a phase it never finished"
        );

        let mut resumed_units = 0;
        let outcome = run_conductor_state_gc(
            &cas,
            &mut state,
            &unified_with(&["wf"]),
            A_GRACE_PERIOD_THAT_OUTLASTS_THE_TEST,
            Some(&cursor),
            || {
                resumed_units += 1;
                false
            },
        )
        .await
        .expect("resume");

        assert!(matches!(outcome, StateGcOutcome::Completed(_)));
        assert_eq!(
            resumed_units, 2,
            "only the units after the marker run again, not the whole phase"
        );
        assert_ne!(
            state.conductor_gc_ran_at, epoch_before,
            "a completed instance phase advances the GC epoch"
        );
    }

    /// A pass stops inside orphan reclamation and resumes after the last hash
    /// it deleted.
    #[tokio::test]
    async fn a_pass_pauses_mid_orphan_phase_and_resumes_without_redoing_units() {
        let cas = InMemoryCas::new();
        let mut orphans = Vec::new();
        for index in 0..4 {
            orphans
                .push(cas.put(bytes::Bytes::from(format!("orphan-{index}"))).await.expect("put"));
        }
        orphans.sort_unstable();
        let mut state = ConductorState::new_empty();

        let mut units = 0;
        let outcome =
            run_conductor_state_gc(&cas, &mut state, &unified_with(&["wf"]), 0, None, || {
                units += 1;
                units == 2
            })
            .await
            .expect("pass");

        let StateGcOutcome::Paused { cursor } = outcome else {
            panic!("the pass must pause after the second orphan, got {outcome:?}");
        };
        assert_eq!(cursor.phase, MaintenancePhase::Orphans);
        assert_eq!(cursor.after.as_deref(), Some(orphans[1].to_string().as_str()));
        cas.bg_engine().run_wal_consumer().await.expect("materialize deletes");
        assert_eq!(
            cas.list_hashes().await.expect("hashes").len(),
            2,
            "the units before the pause are already deleted"
        );

        let mut resumed_units = 0;
        let outcome = run_conductor_state_gc(
            &cas,
            &mut state,
            &unified_with(&["wf"]),
            0,
            Some(&cursor),
            || {
                resumed_units += 1;
                false
            },
        )
        .await
        .expect("resume");

        assert!(matches!(outcome, StateGcOutcome::Completed(_)));
        assert_eq!(resumed_units, 2, "only the orphans after the marker are visited");
        cas.bg_engine().run_wal_consumer().await.expect("materialize deletes");
        assert_eq!(
            cas.list_hashes().await.expect("hashes").len(),
            0,
            "the resumed pass finishes the reclamation"
        );
    }
}

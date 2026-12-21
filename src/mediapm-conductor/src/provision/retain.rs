//! Retain-only and expiry-prune logic.

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

use crate::error::ConductorError;

use super::helpers::sanitize_tool_id;
use super::types::Metadata;
use super::{LEGACY_LOCK_FILE_NAME, LOCK_FILE_NAME, METADATA_FILE_NAME, VERSION};

/// One step of the retain sweep, for a caller that shows its progress.
///
/// The sweep reports what it is about to remove before removing it, so a
/// caller's total is always an upper bound it has already been told about, and
/// then one event per entry that actually went. An entry the sweep skips (an
/// active directory, or one another process holds) reports nothing at all, and
/// an entry whose removal fails reports no `Removed` for itself: the counts are
/// removals, not attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetainEvent {
    /// `entries` filesystem entries (files, symlinks, and directories) were
    /// found under a directory the sweep is removing. The `Removed` events
    /// that follow for that directory add up to at most this many, so a total
    /// may grow by it now and the position catches up as the removals arrive.
    Expected(u64),
    /// One filesystem entry was removed.
    Removed,
}

/// Removes all provisioned tool directories under `tools_dir` whose sanitized
/// names are not present in `active_tool_ids`.
///
/// This is the free-function counterpart of [`super::ProvisionCache::retain_only`],
/// usable without constructing a [`super::ProvisionCache`].  Only entries without
/// active locks are removed; in-use entries are preserved even if they are not
/// in the active set.
///
/// A directory this sweep cannot remove is reported in the answer and the sweep
/// carries on with the rest: one directory that will not go is a warning about
/// that directory, not a reason to leave every other stale entry in place.
/// Callers with a user-facing warning channel are expected to forward the answer
/// there, because nothing else will ever remove those directories.
///
/// # Errors
/// Returns [`ConductorError`] when the tools root cannot be listed at all, since
/// a sweep that cannot see its own entries has nothing to report per entry.
#[expect(clippy::implicit_hasher, reason = "public API uses a concrete HashSet")]
pub async fn retain_only_tool_dirs(
    tools_dir: PathBuf,
    active_tool_ids: HashSet<String>,
) -> Result<Vec<String>, ConductorError> {
    retain_only_tool_dirs_with_progress(tools_dir, active_tool_ids, |_event| {}).await
}

/// [`retain_only_tool_dirs`], reporting each removal to `progress` as it happens.
///
/// `progress` runs on the blocking thread that does the sweep, once per
/// [`RetainEvent`], so a caller can turn the sweep's real removals into a
/// counted progress bar instead of one opaque blocking unit. See [`RetainEvent`]
/// for what is and is not counted.
///
/// # Errors
/// Same as [`retain_only_tool_dirs`].
#[expect(clippy::implicit_hasher, reason = "public API uses a concrete HashSet")]
pub async fn retain_only_tool_dirs_with_progress<F>(
    tools_dir: PathBuf,
    active_tool_ids: HashSet<String>,
    mut progress: F,
) -> Result<Vec<String>, ConductorError>
where
    F: FnMut(RetainEvent) + Send + 'static,
{
    let active: HashSet<String> =
        active_tool_ids.into_iter().map(|id| sanitize_tool_id(&id)).collect();
    let warnings =
        tokio::task::spawn_blocking(move || do_retain_only(&tools_dir, &active, &mut progress))
            .await
            .map_err(|join_err| {
                ConductorError::Internal(format!("retain-only task panicked: {join_err}"))
            })??;
    // Logged as well as returned: this sweep is called both from a sync a person
    // is watching and from maintenance nobody waits for, and the log is the only
    // record the second caller leaves. A caller with a user-facing channel
    // forwards the answer instead of relying on the log.
    for warning in &warnings {
        tracing::warn!("{warning}");
    }
    Ok(warnings)
}

/// Removes all entry directories in `tools_dir` whose name is not in
/// `active_sanitized`, answering one warning per directory it could not remove.
fn do_retain_only(
    tools_dir: &Path,
    active_sanitized: &HashSet<String>,
    progress: &mut impl FnMut(RetainEvent),
) -> Result<Vec<String>, ConductorError> {
    let mut warnings = Vec::new();
    if !tools_dir.exists() {
        return Ok(warnings);
    }
    for entry in fs::read_dir(tools_dir).map_err(|source| ConductorError::Io {
        operation: "enumerating tool-content cache root for retain-only".to_string(),
        path: tools_dir.to_path_buf(),
        source,
    })? {
        let entry = entry.map_err(|source| ConductorError::Io {
            operation: "reading tool-content cache directory entry".to_string(),
            path: tools_dir.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        let Ok(dir_name) = entry.file_name().into_string() else {
            continue;
        };
        if !entry.file_type().is_ok_and(|ty| ty.is_dir()) {
            continue;
        }
        if active_sanitized.contains(&dir_name) {
            continue;
        }

        // A directory that predates the lock rename cannot be locked through
        // the current name, so it would be skipped on every sweep for as long
        // as it exists. It is not in the active set, so reclaim it — unless the
        // build that wrote it still holds its lock, which is the one signal that
        // says its payload may be executing right now.
        match remove_legacy_lock_entry(&path, progress) {
            Ok(LegacyLockEntry::Absent) => {}
            Ok(LegacyLockEntry::Removed) => continue,
            Ok(LegacyLockEntry::InUse) => {
                warnings.push(legacy_entry_in_use_warning(&path));
                continue;
            }
            Err(source) => {
                warnings.push(removal_warning(&path, "under the legacy lock name", &source));
                continue;
            }
        }

        if let Some(warning) =
            remove_current_lock_entry(&path, "an inactive provisioned entry", progress)
        {
            warnings.push(warning);
        }
    }
    Ok(warnings)
}

/// The warning a sweep reports for a directory it wanted gone and could not
/// remove.
///
/// The path and the operating system's own account are both named: the path is
/// what a reader has to delete by hand, and the error is what tells a permission
/// problem from a directory another process still holds something in.
fn removal_warning(path: &Path, what: &str, source: &std::io::Error) -> String {
    format!("could not remove the tool payload directory '{}' ({what}): {source}", path.display())
}

/// Removes `entry_dir` under the lock name this build writes, answering the
/// warning the sweep owes a reader when it could not.
///
/// `None` covers the two outcomes that are not failures: the directory is gone,
/// and another process holds its lock, which is what the lock is for and what a
/// later sweep reclaims once that process finishes.
///
/// A `lock` that cannot be opened at all, and a lock call that fails for a
/// reason other than contention, are both failures this sweep has to report. The
/// sweep is the only thing that removes these directories, so silence leaves one
/// for the life of the store with nothing saying why it survived, while the
/// pre-rename branch beside it already warns about the same kind of leftover.
fn remove_current_lock_entry(
    entry_dir: &Path,
    what: &str,
    progress: &mut impl FnMut(RetainEvent),
) -> Option<String> {
    let lock_path = entry_dir.join(LOCK_FILE_NAME);
    let lock_file = match std::fs::OpenOptions::new().read(true).write(true).open(&lock_path) {
        Ok(lock_file) => lock_file,
        Err(source) => return Some(removal_warning(entry_dir, what, &source)),
    };

    // The probe takes an exclusive lock non-blockingly, so a live user of the
    // payload keeps its directory: that user holds the lock for as long as it
    // reads the bytes.
    match lock_file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return None,
        // Not contention: the operating system refused the lock itself, which is
        // a fact about this entry rather than about another process.
        Err(std::fs::TryLockError::Error(source)) => {
            return Some(removal_warning(entry_dir, what, &source));
        }
    }

    // Windows cannot remove a directory that still has an open handle inside it,
    // so the probe goes first there; elsewhere the binding outlives the removal
    // and a would-be user cannot take the lock in the gap between check and
    // delete.
    #[cfg(windows)]
    drop(lock_file);

    remove_entry_counted(entry_dir, progress)
        .err()
        .map(|source| removal_warning(entry_dir, what, &source))
}

/// Removes `path` and everything under it, reporting what is removed.
///
/// A directory reports its children as [`RetainEvent::Expected`] before
/// touching any of them, then removes each child in turn, and only reports
/// itself as removed once its removal succeeds. A child directory is already
/// covered by its parent's count and only reports its own children. That
/// ordering is what keeps a caller's position at or below its total and lets it
/// reach the total: every `Removed` was announced exactly once, and an entry
/// whose removal fails is never counted. A file or symlink is removed as
/// itself; its parent's `Expected` already covered it.
///
/// The removal matches what `fs::remove_dir_all` would have done on the same
/// platform, which is what this replaced: on Windows a directory symlink or
/// junction is unlinked as a directory (never followed into its target) and a
/// read-only entry has its attribute cleared first, because `remove_file` and
/// `remove_dir` refuse one there. On POSIX a symlink is removed as a file, and
/// the containing directory's write permission is all a removal needs.
///
/// # Errors
/// The I/O failure that stopped the removal. Entries removed before it stay
/// counted, so the caller's counts remain the truth about the disk.
fn remove_entry_counted(
    path: &Path,
    progress: &mut impl FnMut(RetainEvent),
) -> std::io::Result<()> {
    remove_entry_counted_inner(path, progress, true)
}

/// [`remove_entry_counted`] with `announce_self` saying whether the caller's
/// `Expected` already covered this entry. A child is announced by its parent's
/// count, so only the root announces itself; announcing it again would make the
/// total larger than the tree and leave the bar permanently short of its end.
fn remove_entry_counted_inner(
    path: &Path,
    progress: &mut impl FnMut(RetainEvent),
    announce_self: bool,
) -> std::io::Result<()> {
    let metadata = removal_metadata(path)?;
    // On Windows a directory symlink or junction is a reparse point: `is_dir`
    // is false for it, `remove_file` refuses it, and `remove_dir` unlinks the
    // reparse point itself without touching its target -- exactly what
    // `remove_dir_all` does. Recursing into it instead would follow the link
    // and delete the target's contents.
    #[cfg(windows)]
    if metadata.file_type().is_symlink() && fs::metadata(path).is_ok_and(|target| target.is_dir()) {
        if announce_self {
            progress(RetainEvent::Expected(1));
        }
        clear_read_only_before_removal(path, &metadata)?;
        fs::remove_dir(path)?;
        progress(RetainEvent::Removed);
        return Ok(());
    }
    if metadata.is_dir() {
        // Collected first: removing entries while their directory is being
        // read is not portable, and the count has to be known before the first
        // removal to be useful as a total.
        let children: Vec<PathBuf> = fs::read_dir(path)?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<Result<_, _>>()?;
        progress(RetainEvent::Expected(children.len() as u64 + u64::from(announce_self)));
        for child in children {
            remove_entry_counted_inner(&child, progress, false)?;
        }
        clear_read_only_before_removal(path, &metadata)?;
        fs::remove_dir(path)?;
        progress(RetainEvent::Removed);
    } else {
        clear_read_only_before_removal(path, &metadata)?;
        fs::remove_file(path)?;
        progress(RetainEvent::Removed);
    }
    Ok(())
}

/// The metadata a removal decides from: the entry's own, never its target's.
///
/// A link's attributes belong to the link. Following the link would decide
/// about the target instead: a read-only target would have the sweep clear an
/// attribute it is not removing, and a dangling link would fail the whole
/// removal with `NotFound` even though unlinking it works.
fn removal_metadata(path: &Path) -> std::io::Result<fs::Metadata> {
    fs::symlink_metadata(path)
}

/// Clears a read-only attribute so Windows will remove the entry.
///
/// `metadata` is the entry's own, from [`removal_metadata`]. `remove_dir_all`
/// does this for every entry it deletes, files and directories alike;
/// `remove_file` and `remove_dir` do not, so a payload a user protected would
/// make the whole entry survive its own removal. On POSIX the containing
/// directory's write permission governs the removal, so nothing is changed
/// there.
#[cfg_attr(
    not(windows),
    expect(
        clippy::unnecessary_wraps,
        reason = "the fallible signature is shared with the Windows body, where clearing the attribute can fail"
    )
)]
#[cfg_attr(
    windows,
    expect(
        clippy::permissions_set_readonly_false,
        reason = "Windows refuses to remove a read-only file, so the attribute is cleared before the removal; the entry is going away, so there is no mode left to preserve"
    )
)]
fn clear_read_only_before_removal(path: &Path, metadata: &fs::Metadata) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        if !metadata.permissions().readonly() {
            return Ok(());
        }
        let mut permissions = metadata.permissions();
        permissions.set_readonly(false);
        fs::set_permissions(path, permissions)
    }

    #[cfg(not(windows))]
    {
        let _ = (path, metadata);
        Ok(())
    }
}

/// What the sweep found when it looked at a directory for the pre-rename lock
/// name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LegacyLockEntry {
    /// The directory carries the current lock name, or no lock name at all:
    /// it is not this sweep's legacy case.
    Absent,
    /// The directory carried only the old lock name, nothing held that lock,
    /// and the directory is gone.
    Removed,
    /// The directory carried only the old lock name and a process other than
    /// this one holds it, so its payload may be executing right now.
    InUse,
}

/// Removes `entry_dir` when it carries the lock name this build no longer
/// writes, and answers what it found.
///
/// A directory with `.lock` and no `lock` was extracted by an older build. The
/// rename means nothing can take its lock through the current name, so the
/// sweep that reaches it can only skip it or remove it, and skipping leaves it
/// for every later sweep to skip again.
///
/// Skipping is not the same as being unable to check, though: a build that
/// predates the rename still holds a shared lock on `.lock` for as long as it
/// uses the payload, and that lock is the one guard on this file that still
/// works. So the lock is probed before the directory goes, and a held lock keeps
/// it.
///
/// The probe is also held for as long as the removal takes, so that build cannot
/// take the lock in the gap between the check and the delete and start executing
/// bytes that are going away. Windows is the exception, because a directory that
/// still has an open handle inside it cannot be removed at all; there the probe
/// is released first, and the check above is the strongest signal the platform
/// offers.
///
/// # Errors
/// Returns the I/O failure that stopped the removal, for the caller to report.
/// A directory that will not go is reported rather than swallowed: the sweep is
/// the only thing that will ever remove it, so silence here means it stays for
/// the life of the store. The caller reports it and carries on with the other
/// entries, which is why this answers the failure instead of raising it.
fn remove_legacy_lock_entry(
    entry_dir: &Path,
    progress: &mut impl FnMut(RetainEvent),
) -> Result<LegacyLockEntry, std::io::Error> {
    let legacy_lock_path = entry_dir.join(LEGACY_LOCK_FILE_NAME);
    if !legacy_lock_path.exists() || entry_dir.join(LOCK_FILE_NAME).exists() {
        return Ok(LegacyLockEntry::Absent);
    }

    let lock_file = match std::fs::OpenOptions::new().read(true).write(true).open(&legacy_lock_path)
    {
        Ok(lock_file) => lock_file,
        // The file was there when this function checked and is gone now: a
        // concurrent sweep removed the directory, which is the outcome this
        // call wanted anyway.
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            return Ok(LegacyLockEntry::Removed);
        }
        Err(source) => return Err(source),
    };

    // The probe takes an exclusive lock, so a shared lock held by an older build
    // counts as held.
    match lock_file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return Ok(LegacyLockEntry::InUse),
        Err(std::fs::TryLockError::Error(source)) => return Err(source),
    }

    #[cfg(windows)]
    drop(lock_file);

    // Everywhere else the binding's lifetime is the removal's: it is not dropped
    // above, so the lock is still held while the directory goes.
    remove_entry_counted(entry_dir, progress)?;
    Ok(LegacyLockEntry::Removed)
}

/// The warning a sweep reports for an entry it keeps because its metadata was
/// written by a different build.
///
/// The failure this names is not an I/O error: the entry is intact and the sweep
/// simply cannot age it, because its age is recorded in a metadata shape this
/// build does not read. A reader needs the path and both version numbers, since
/// the mismatch is what says the entry belongs to another build.
///
/// This condition is permanent where the two arms above it are not: an entry
/// another build wrote stays mismatched for as long as it exists, so the report
/// repeats on every sweep that sees it rather than clearing once the fault does.
fn mismatched_metadata_version_warning(entry_dir: &Path, found: u32) -> String {
    format!(
        "kept the tool payload directory '{}': its metadata names version {found} and this build \
         writes version {VERSION}, so this sweep cannot age it; remove it once no build that wrote \
         it needs it",
        entry_dir.display()
    )
}

/// The warning a sweep reports for a pre-rename entry another process holds.
///
/// The failure this names is not an I/O error: the directory is fine and the
/// sweep simply must not touch it. A reader needs the path to delete by hand
/// once nothing runs, and needs to know that the reason it survived is a live
/// user rather than a permission problem.
fn legacy_entry_in_use_warning(entry_dir: &Path) -> String {
    format!(
        "kept the tool payload directory '{}': it still carries the pre-rename lock '{}', which \
         another process holds; remove it once no mediapm process runs",
        entry_dir.display(),
        LEGACY_LOCK_FILE_NAME
    )
}

/// Removes provisioning entries that have not been used within `ttl_seconds`,
/// answering one warning per directory it could not remove.
///
/// The answer reaches a user only through the automatic sweep's log, because
/// this runs where nobody is waiting on it; the alternative — dropping the
/// failure — leaves a directory that every later sweep also fails to remove
/// with nothing anywhere saying so.
pub(crate) fn prune_expired_entries(
    tools_dir: &Path,
    now: u64,
    ttl_seconds: u64,
) -> Result<Vec<String>, ConductorError> {
    let mut warnings = Vec::new();
    if !tools_dir.exists() {
        return Ok(warnings);
    }

    let cutoff = now.saturating_sub(ttl_seconds);

    let entries = fs::read_dir(tools_dir).map_err(|source| ConductorError::Io {
        operation: "enumerating tool-content cache root".to_string(),
        path: tools_dir.to_path_buf(),
        source,
    })?;

    for entry in entries {
        let entry = entry.map_err(|source| ConductorError::Io {
            operation: "reading tool-content cache directory entry".to_string(),
            path: tools_dir.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        if !entry.file_type().is_ok_and(|ty| ty.is_dir()) {
            continue;
        }

        // An entry whose age cannot be read is not one this sweep may remove:
        // it cannot prove the entry is expired, so it keeps it and says why —
        // the same reason the lock branches below warn instead of skipping.
        // A directory mid-extraction is the one case this reports too, and its
        // own lock is what stops the removal, so the report names a directory
        // that will be reclaimed by the sweep after that extraction finishes.
        let metadata_path = path.join(METADATA_FILE_NAME);
        let raw = match fs::read_to_string(&metadata_path) {
            Ok(raw) => raw,
            Err(source) => {
                warnings.push(removal_warning(&path, "metadata could not be read", &source));
                continue;
            }
        };
        let metadata = match serde_json::from_str::<Metadata>(&raw) {
            Ok(metadata) => metadata,
            // The parse failure is a `serde_json` error, and the warning helper
            // speaks in I/O failures; carrying it as one keeps every warning
            // this sweep emits in a single shape, and `InvalidData` is what the
            // failure is.
            Err(source) => {
                warnings.push(removal_warning(
                    &path,
                    "metadata does not parse",
                    &std::io::Error::new(std::io::ErrorKind::InvalidData, source),
                ));
                continue;
            }
        };
        // An entry whose metadata names another version is one this build
        // cannot age, so the sweep keeps it and says why. Keeping it in silence
        // is what this arm did before: the sweep is the only thing that ever
        // removes these directories, so an entry left by another build survived
        // the life of the store while every sweep reported success.
        if metadata.version != VERSION {
            warnings.push(mismatched_metadata_version_warning(&path, metadata.version));
            continue;
        }
        if metadata.last_used_unix_seconds > cutoff {
            continue;
        }

        // An expired entry from before the lock rename cannot be locked
        // through the current name and would otherwise never be reclaimed.
        match remove_legacy_lock_entry(&path, &mut |_event| {}) {
            Ok(LegacyLockEntry::Absent) => {}
            Ok(LegacyLockEntry::Removed) => continue,
            Ok(LegacyLockEntry::InUse) => {
                warnings.push(legacy_entry_in_use_warning(&path));
                continue;
            }
            Err(source) => {
                warnings.push(removal_warning(
                    &path,
                    "expired, under the legacy lock name",
                    &source,
                ));
                continue;
            }
        }

        if let Some(warning) = remove_current_lock_entry(&path, "expired", &mut |_event| {}) {
            warnings.push(warning);
        }
    }

    Ok(warnings)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use mediapm_utils::temp::output_dir;

    use super::*;
    use crate::provision::DEFAULT_PROVISION_TTL_SECONDS;

    /// Writes an entry directory with the files a sweep looks at.
    fn seed_entry(tools_dir: &Path, name: &str, lock_name: &str, last_used: u64) {
        let entry = tools_dir.join(name);
        fs::create_dir_all(entry.join("payload")).expect("entry payload dir");
        fs::write(entry.join(lock_name), b"").expect("entry lock file");
        let metadata = format!(
            "{{\"version\":{VERSION},\"content_map\":{{}},\"last_used_unix_seconds\":{last_used}}}"
        );
        fs::write(entry.join(METADATA_FILE_NAME), metadata).expect("entry metadata");
    }

    /// A directory extracted before the lock rename cannot be locked through
    /// the current name, so it is reclaimed instead of skipped forever.
    ///
    /// Skipping is the failure this pins: a directory nothing can lock is a
    /// directory every later sweep skips, so it survives until a person deletes
    /// it by hand, and the sweep that should have reclaimed it reports success.
    #[tokio::test]
    async fn regression_a_legacy_lock_directory_is_reclaimed() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "legacy", LEGACY_LOCK_FILE_NAME, 0);
        seed_entry(tools_dir.path(), "current", LOCK_FILE_NAME, 0);

        retain_only_tool_dirs(
            tools_dir.path().to_path_buf(),
            HashSet::from(["current".to_string()]),
        )
        .await
        .expect("retain");

        assert!(
            !tools_dir.path().join("legacy").exists(),
            "a directory carrying only the old lock name has to be reclaimed"
        );
        assert!(
            tools_dir.path().join("current").exists(),
            "a directory carrying the current lock name is this sweep's to keep"
        );
    }

    /// The expiry sweep reclaims a legacy directory once its TTL has passed,
    /// and leaves a legacy directory that is still inside the TTL alone.
    ///
    /// The TTL is the second thing that decides whether an entry is still
    /// wanted, so a rename must not turn it into a reason to delete an entry
    /// that is in use by the build that wrote it.
    #[test]
    fn a_legacy_lock_directory_is_reclaimed_only_after_its_ttl() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "expired", LEGACY_LOCK_FILE_NAME, 0);
        seed_entry(
            tools_dir.path(),
            "fresh",
            LEGACY_LOCK_FILE_NAME,
            1_000 + DEFAULT_PROVISION_TTL_SECONDS,
        );

        prune_expired_entries(
            tools_dir.path(),
            1_000 + DEFAULT_PROVISION_TTL_SECONDS + 1,
            DEFAULT_PROVISION_TTL_SECONDS,
        )
        .expect("prune");

        assert!(!tools_dir.path().join("expired").exists());
        assert!(tools_dir.path().join("fresh").exists());
    }

    /// The sweep ages entries against the TTL it is given, not a fixed one,
    /// and an entry exactly at the TTL is expired: the cutoff is inclusive.
    #[test]
    fn a_custom_ttl_decides_what_the_sweep_removes() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "old", LOCK_FILE_NAME, 1_000);
        seed_entry(tools_dir.path(), "boundary", LOCK_FILE_NAME, 1_100);
        seed_entry(tools_dir.path(), "recent", LOCK_FILE_NAME, 1_500);

        // now = 1600: ages are 600, 500 and 100, so a 500s TTL expires the
        // first two and keeps the last.
        prune_expired_entries(tools_dir.path(), 1_600, 500).expect("prune");

        assert!(!tools_dir.path().join("old").exists());
        assert!(
            !tools_dir.path().join("boundary").exists(),
            "an entry whose age equals the TTL is expired"
        );
        assert!(tools_dir.path().join("recent").exists());
    }

    /// A zero TTL expires every entry at the next sweep: the cutoff is `now`,
    /// and no entry's last use is in the future.
    #[test]
    fn a_zero_ttl_expires_every_entry() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "just-used", LOCK_FILE_NAME, 1_000);

        prune_expired_entries(tools_dir.path(), 1_000, 0).expect("prune");

        assert!(!tools_dir.path().join("just-used").exists());
    }

    /// A pre-rename entry whose old lock is still held is kept and reported.
    ///
    /// The lock under `.lock` is the one guard that still works on such a
    /// directory: a build that predates the rename takes it for as long as it
    /// uses the payload, so deleting the directory on a name test alone deletes
    /// bytes that build may be executing. Once nothing holds it, the same sweep
    /// reclaims the directory — the two halves are one test because the point is
    /// that the check reads the lock, not that a directory is forever exempt.
    #[tokio::test]
    async fn regression_a_legacy_lock_directory_in_use_is_kept() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "legacy-in-use", LEGACY_LOCK_FILE_NAME, 0);

        let legacy_lock_path = tools_dir.path().join("legacy-in-use").join(LEGACY_LOCK_FILE_NAME);
        // Shared, because that is how a build that predates the rename holds it
        // while it executes the payload.
        let held_by_older_build = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&legacy_lock_path)
            .expect("open the legacy lock file as an older build would");
        held_by_older_build.try_lock_shared().expect("an older build holds the shared lock");

        let warnings = retain_only_tool_dirs(tools_dir.path().to_path_buf(), HashSet::new())
            .await
            .expect("retain");

        assert!(
            tools_dir.path().join("legacy-in-use").exists(),
            "a pre-rename payload another process holds is not this sweep's to delete"
        );
        assert_eq!(warnings.len(), 1, "the kept directory has to be reported: {warnings:?}");
        assert!(
            warnings[0].contains("legacy-in-use"),
            "the report has to name the directory: {warnings:?}"
        );
        assert!(
            warnings[0].contains("another process holds"),
            "the report has to say why it was kept: {warnings:?}"
        );

        drop(held_by_older_build);
        retain_only_tool_dirs(tools_dir.path().to_path_buf(), HashSet::new())
            .await
            .expect("retain");
        assert!(
            !tools_dir.path().join("legacy-in-use").exists(),
            "once nothing holds the old lock, the sweep reclaims the directory"
        );
    }

    /// The number of filesystem entries under `path`, counting the root
    /// itself: the same unit [`RetainEvent`] counts in.
    fn count_entries(path: &Path) -> u64 {
        let metadata = fs::symlink_metadata(path).expect("entry metadata");
        if metadata.is_dir() {
            1 + fs::read_dir(path)
                .expect("read entry dir")
                .map(|entry| count_entries(&entry.expect("entry").path()))
                .sum::<u64>()
        } else {
            1
        }
    }

    /// The events a sweep reports, replayed into `(announced, removed)`.
    fn replayed(events: &[RetainEvent]) -> (u64, u64) {
        events.iter().fold((0, 0), |(announced, removed), event| match event {
            RetainEvent::Expected(entries) => (announced + entries, removed),
            RetainEvent::Removed => (announced, removed + 1),
        })
    }

    /// The sweep reports every entry it removes, and its announcements cover
    /// exactly the tree that goes, for both lock generations.
    ///
    /// The assertion is against a disk count taken before the sweep, not
    /// against the events' own arithmetic: a sweep that under-reports both its
    /// announcements and its removals would still look self-consistent.
    #[tokio::test]
    async fn retain_progress_counts_every_removed_entry() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "stale-current", LOCK_FILE_NAME, 0);
        seed_entry(tools_dir.path(), "stale-legacy", LEGACY_LOCK_FILE_NAME, 0);
        seed_entry(tools_dir.path(), "active", LOCK_FILE_NAME, 0);
        // Nested entries, so the count covers files and directories at more
        // than one depth rather than a flat directory.
        let nested = tools_dir.path().join("stale-current").join("payload").join("nested");
        fs::create_dir_all(&nested).expect("nested payload dir");
        fs::write(nested.join("file"), b"bytes").expect("nested payload file");

        let expected = count_entries(&tools_dir.path().join("stale-current"))
            + count_entries(&tools_dir.path().join("stale-legacy"));
        let active_entries = count_entries(&tools_dir.path().join("active"));

        let events = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&events);
        retain_only_tool_dirs_with_progress(
            tools_dir.path().to_path_buf(),
            HashSet::from(["active".to_string()]),
            move |event| recorder.lock().expect("event recorder").push(event),
        )
        .await
        .expect("retain");

        let events = events.lock().expect("event recorder").clone();
        let (announced, removed) = replayed(&events);
        assert_eq!(
            removed, expected,
            "every removed file, directory, and lock file is counted once: {events:?}"
        );
        assert_eq!(
            announced, expected,
            "the total grows to exactly the tree that is removed, never past it: {events:?}"
        );
        assert!(
            active_entries > 0 && announced < expected + active_entries,
            "an active directory is kept and contributes nothing to the count: {events:?}"
        );
        assert!(!tools_dir.path().join("stale-current").exists());
        assert!(!tools_dir.path().join("stale-legacy").exists());
        assert!(tools_dir.path().join("active").exists());
    }

    /// A directory another process holds is skipped without being counted, and
    /// the same sweep counts it once the lock is gone.
    ///
    /// The lock is the reason the directory survives, so counting it as removed
    /// would make the bar claim work the sweep refused to do. The second half is
    /// the non-vacuity check: the count is not zero because the sweep never
    /// counts anything.
    #[tokio::test]
    async fn retain_progress_does_not_count_a_locked_entry() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "locked", LOCK_FILE_NAME, 0);
        let entry = tools_dir.path().join("locked");
        let expected = count_entries(&entry);
        let lock_path = entry.join(LOCK_FILE_NAME);
        // Shared, because that is how a live user of the payload holds it.
        let held = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lock_path)
            .expect("open the entry lock as a live user would");
        held.try_lock_shared().expect("a live user holds the shared lock");

        let events = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&events);
        retain_only_tool_dirs_with_progress(
            tools_dir.path().to_path_buf(),
            HashSet::new(),
            move |event| recorder.lock().expect("event recorder").push(event),
        )
        .await
        .expect("retain");

        assert!(
            events.lock().expect("event recorder").is_empty(),
            "a locked directory is skipped without announcing or counting anything: {:?}",
            events.lock().expect("event recorder")
        );
        assert!(entry.exists(), "a live user keeps the directory");

        drop(held);
        let events = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&events);
        retain_only_tool_dirs_with_progress(
            tools_dir.path().to_path_buf(),
            HashSet::new(),
            move |event| recorder.lock().expect("event recorder").push(event),
        )
        .await
        .expect("retain");

        let events = events.lock().expect("event recorder").clone();
        let (announced, removed) = replayed(&events);
        assert_eq!(
            removed, expected,
            "once nothing holds it, the same tree is counted: {events:?}"
        );
        assert_eq!(announced, expected, "and announced exactly: {events:?}");
        assert!(!entry.exists());
    }

    /// A symlink inside a removed entry is removed as itself, never followed.
    ///
    /// The sweep counts and deletes the link as one entry; the directory it
    /// names lives outside the entry and keeps its contents. `remove_dir_all`
    /// has the same rule (it unlinks the link), and the Windows arm depends on
    /// it for directory symlinks and junctions, where `remove_dir` unlinks the
    /// reparse point. On POSIX a directory symlink is removed as a file.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlink_is_counted_and_removed_without_following_it() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "stale", LOCK_FILE_NAME, 0);
        let target = output_dir().expect("symlink target dir");
        fs::write(target.path().join("keep"), b"bytes").expect("target file");
        let link = tools_dir.path().join("stale").join("payload").join("link");
        std::os::unix::fs::symlink(target.path(), &link).expect("seed the directory symlink");

        let expected = count_entries(&tools_dir.path().join("stale"));

        let events = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&events);
        retain_only_tool_dirs_with_progress(
            tools_dir.path().to_path_buf(),
            HashSet::new(),
            move |event| recorder.lock().expect("event recorder").push(event),
        )
        .await
        .expect("retain");

        let events = events.lock().expect("event recorder").clone();
        let (announced, removed) = replayed(&events);
        assert_eq!(removed, expected, "the link counts as one entry, not its target: {events:?}");
        assert_eq!(announced, expected, "and is announced exactly once: {events:?}");
        assert!(fs::symlink_metadata(&link).is_err(), "the link itself is gone with its entry");
        assert!(
            target.path().join("keep").exists(),
            "the target is outside the entry and survives: the sweep does not follow the link"
        );
    }

    /// The removal's attribute decision reads the entry's own metadata, never
    /// its target's.
    ///
    /// This is the part of the Windows read-only handling a POSIX host can
    /// prove: [`removal_metadata`] must answer for the link itself. Following
    /// it would decide about the target -- here a read-only file, all of whose
    /// write bits are gone, so following metadata would ask to clear an
    /// attribute the removal does not touch -- and a dangling link would fail
    /// the whole removal with `NotFound` even though unlinking it works.
    #[cfg(unix)]
    #[test]
    fn removal_metadata_does_not_follow_a_link() {
        use std::os::unix::fs::PermissionsExt;

        let dir = output_dir().expect("temp dir");
        let target = dir.path().join("target");
        fs::write(&target, b"bytes").expect("target file");
        let mut permissions = fs::metadata(&target).expect("target metadata").permissions();
        permissions.set_mode(0o444);
        fs::set_permissions(&target, permissions).expect("make the target read-only");
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&target, &link).expect("link to the target");
        let dangling = dir.path().join("dangling");
        std::os::unix::fs::symlink(dir.path().join("missing"), &dangling).expect("dangling link");

        let link_metadata = removal_metadata(&link).expect("a link has metadata of its own");
        assert!(
            !link_metadata.permissions().readonly(),
            "a link's own permissions are not its target's"
        );
        assert!(
            fs::metadata(&link).expect("target metadata").permissions().readonly(),
            "the target is read-only, so following metadata would say otherwise"
        );
        assert!(
            removal_metadata(&dangling).is_ok(),
            "a dangling link still has metadata; following it would fail the removal"
        );
    }

    /// The retain set is compared by sanitized name, so an active legacy
    /// directory is left for the next materialize to rebuild rather than
    /// removed underneath a configured tool.
    #[tokio::test]
    async fn an_active_legacy_lock_directory_is_kept() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "active", LEGACY_LOCK_FILE_NAME, 0);

        retain_only_tool_dirs(
            tools_dir.path().to_path_buf(),
            HashSet::from(["active".to_string()]),
        )
        .await
        .expect("retain");

        assert!(
            tools_dir.path().join("active").exists(),
            "retain removes what is not active; an active entry is rebuilt by its next materialize"
        );
    }

    /// A held probe is exclusive, so a second one has to be refused for as long
    /// as the first is alive.
    ///
    /// This pins the operating-system behaviour the removal relies on: the sweep
    /// holds the probe across `remove_dir_all` so a build that predates the lock
    /// rename cannot take the lock in the gap between the check and the delete
    /// and start executing bytes that are going away. The assertion is on the
    /// second probe rather than on the removal because the removal is synchronous
    /// and offers no window a test can observe from outside; if the lock did not
    /// exclude a second holder, the held probe would guard nothing.
    #[test]
    fn strict_a_held_legacy_lock_still_blocks_a_second_probe() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "legacy", LEGACY_LOCK_FILE_NAME, 0);
        let legacy_lock_path = tools_dir.path().join("legacy").join(LEGACY_LOCK_FILE_NAME);

        let held = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&legacy_lock_path)
            .expect("open the legacy lock as the sweep does");
        held.try_lock().expect("the sweep's own probe takes the exclusive lock");

        let second = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&legacy_lock_path)
            .expect("open a second handle on the same file");
        assert!(
            matches!(second.try_lock(), Err(std::fs::TryLockError::WouldBlock)),
            "a second exclusive probe has to be refused while the first guard is alive"
        );

        drop(held);
        second.try_lock().expect("once the first guard is gone the second probe takes the lock");
    }

    /// A `lock` that cannot be opened is reported, not skipped.
    ///
    /// The pre-rename branch beside it already warns about a leftover it cannot
    /// take; this branch used to `continue` in silence, so an entry whose `lock`
    /// had been replaced or damaged survived every sweep with nothing anywhere
    /// saying why — the sweep is the only thing that ever removes these
    /// directories.
    #[test]
    fn regression_an_unopenable_lock_is_reported_not_skipped() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "unopenable", LOCK_FILE_NAME, 0);
        let entry = tools_dir.path().join("unopenable");
        // A directory where the lock file belongs cannot be opened for writing,
        // which is the shape of a store something damaged rather than one another
        // process holds.
        fs::remove_file(entry.join(LOCK_FILE_NAME)).expect("remove the seeded lock");
        fs::create_dir(entry.join(LOCK_FILE_NAME)).expect("seed a directory named lock");

        let warnings = prune_expired_entries(
            tools_dir.path(),
            DEFAULT_PROVISION_TTL_SECONDS + 1,
            DEFAULT_PROVISION_TTL_SECONDS,
        )
        .expect("prune");

        assert!(entry.exists(), "an entry whose lock cannot be opened is not removed");
        assert_eq!(warnings.len(), 1, "the unopenable entry has to be reported: {warnings:?}");
        assert!(
            warnings[0].contains("unopenable"),
            "the report has to name the directory to delete by hand: {warnings:?}"
        );
        assert!(
            warnings[0].contains("could not remove"),
            "the report has to say what failed: {warnings:?}"
        );
    }

    /// An entry whose metadata cannot be read or parsed is reported, not
    /// skipped.
    ///
    /// An entry's age lives in its metadata, so a sweep that cannot read it
    /// cannot prove the entry is expired and must keep it. Keeping it in silence
    /// is the failure this pins: the sweep is the only thing that ever removes
    /// these directories, so a directory it can never age survives the life of
    /// the store while every sweep reports success.
    #[test]
    fn regression_an_entry_with_unparseable_metadata_is_reported_not_skipped() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "unreadable", LOCK_FILE_NAME, 0);
        seed_entry(tools_dir.path(), "unparseable", LOCK_FILE_NAME, 0);
        let unreadable = tools_dir.path().join("unreadable");
        let unparseable = tools_dir.path().join("unparseable");
        // A directory where the metadata file belongs cannot be read as text,
        // and the truncated file is valid I/O of the wrong content.
        fs::remove_file(unreadable.join(METADATA_FILE_NAME)).expect("remove the seeded metadata");
        fs::create_dir(unreadable.join(METADATA_FILE_NAME))
            .expect("seed a directory named metadata");
        fs::write(unparseable.join(METADATA_FILE_NAME), b"{\"version\":")
            .expect("truncate metadata");

        let warnings = prune_expired_entries(
            tools_dir.path(),
            DEFAULT_PROVISION_TTL_SECONDS + 1,
            DEFAULT_PROVISION_TTL_SECONDS,
        )
        .expect("prune");

        assert!(unreadable.exists(), "an entry whose metadata cannot be read is not removed");
        assert!(unparseable.exists(), "an entry whose metadata does not parse is not removed");
        assert_eq!(
            warnings.len(),
            2,
            "each entry the sweep could not age has to be reported: {warnings:?}"
        );
        assert!(
            warnings.iter().any(|warning| warning.contains("unreadable")
                && warning.contains("metadata could not be read")),
            "the report has to name the entry and say the read failed: {warnings:?}"
        );
        assert!(
            warnings.iter().any(|warning| warning.contains("unparseable")
                && warning.contains("metadata does not parse")),
            "the report has to name the entry and say the parse failed: {warnings:?}"
        );
    }

    /// An entry whose metadata names another version is reported, not skipped.
    ///
    /// The entry cannot be aged by this build — its `version` is a shape this
    /// build does not read — so the sweep must keep it. Keeping it without a word
    /// leaves it for the life of the store with nothing anywhere saying why it
    /// survived, which is the same silence the two arms above this one were
    /// changed to end.
    #[test]
    fn regression_an_entry_from_another_metadata_version_is_reported_not_skipped() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "newer", LOCK_FILE_NAME, 0);
        let newer = tools_dir.path().join("newer");
        // An expired age under a version this build does not write: the entry is
        // past its TTL by the only field this build would read, and that field
        // is not the one the entry was aged by.
        let foreign = VERSION + 1;
        fs::write(
            newer.join(METADATA_FILE_NAME),
            format!("{{\"version\":{foreign},\"content_map\":{{}},\"last_used_unix_seconds\":0}}"),
        )
        .expect("rewrite the seeded metadata under another version");

        let warnings = prune_expired_entries(
            tools_dir.path(),
            DEFAULT_PROVISION_TTL_SECONDS + 1,
            DEFAULT_PROVISION_TTL_SECONDS,
        )
        .expect("prune");

        assert!(newer.exists(), "an entry from another metadata version is not removed");
        assert_eq!(warnings.len(), 1, "the retained entry has to be reported: {warnings:?}");
        assert!(
            warnings[0].contains("newer"),
            "the report has to name the directory to delete by hand: {warnings:?}"
        );
        assert!(
            warnings[0].contains(&format!("version {foreign}")),
            "the report has to name the version the entry carries: {warnings:?}"
        );
        assert!(
            warnings[0].contains(&format!("version {VERSION}")),
            "the report has to name the version this build writes: {warnings:?}"
        );
        assert!(
            warnings[0].contains("cannot age"),
            "the report has to say why the entry survived: {warnings:?}"
        );
    }

    /// Makes an entry directory unremovable by the current process, using the
    /// platform's own permission mechanism.
    ///
    /// On POSIX, dropping read permission from the directory prevents listing
    /// its children while keeping search permission so the lock file still opens.
    /// On Windows, readonly attributes on the directory's files make
    /// `remove_dir_all` fail with access denied.
    fn make_entry_dir_unremovable(path: &Path) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut permissions =
                fs::metadata(path).expect("entry directory metadata").permissions();
            permissions.set_mode(0o300);
            fs::set_permissions(path, permissions).expect("set entry directory mode");
        }
        #[cfg(not(unix))]
        {
            for entry in fs::read_dir(path).expect("read blocked dir") {
                let entry = entry.expect("blocked dir entry");
                let mut permissions = entry.metadata().expect("entry metadata").permissions();
                permissions.set_readonly(true);
                fs::set_permissions(entry.path(), permissions).expect("make entry file readonly");
            }
        }
    }

    /// Restores an entry directory made unremovable by [`make_entry_dir_unremovable`].
    fn restore_entry_dir(path: &Path) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut permissions =
                fs::metadata(path).expect("entry directory metadata").permissions();
            permissions.set_mode(0o700);
            fs::set_permissions(path, permissions).expect("restore entry directory mode");
        }
        #[cfg(not(unix))]
        {
            for entry in fs::read_dir(path).expect("read blocked dir") {
                let entry = entry.expect("blocked dir entry");
                let mut permissions = entry.metadata().expect("entry metadata").permissions();
                #[expect(
                    clippy::permissions_set_readonly_false,
                    reason = "clearing readonly restores write access; the lint is a Unix portability warning"
                )]
                permissions.set_readonly(false);
                fs::set_permissions(entry.path(), permissions).expect("clear readonly");
            }
        }
    }

    /// A directory the sweep cannot remove is reported, and the sweep still
    /// removes the other stale entries.
    ///
    /// Both halves matter. Swallowing the failure leaves a directory that no
    /// later sweep reports either, so the store keeps it for the life of the
    /// workspace with nothing saying why; aborting the pass instead leaves every
    /// other stale entry behind because of one directory that would not go.
    #[tokio::test]
    async fn regression_a_failed_tool_dir_removal_is_reported() {
        let tools_dir = output_dir().expect("tools dir");
        seed_entry(tools_dir.path(), "blocked", LOCK_FILE_NAME, 0);
        seed_entry(tools_dir.path(), "removable", LOCK_FILE_NAME, 0);
        seed_entry(tools_dir.path(), "kept", LOCK_FILE_NAME, 0);
        let blocked = tools_dir.path().join("blocked");
        make_entry_dir_unremovable(&blocked);

        let warnings = retain_only_tool_dirs(
            tools_dir.path().to_path_buf(),
            HashSet::from(["kept".to_string()]),
        )
        .await
        .expect("a sweep that cannot remove one entry still finishes");

        assert!(
            !tools_dir.path().join("removable").exists(),
            "one unremovable entry must not stop the sweep removing the others"
        );
        assert!(
            tools_dir.path().join("kept").exists(),
            "the retain set is decided before removal, so an active entry stays"
        );

        if blocked.exists() {
            restore_entry_dir(&blocked);
            assert_eq!(
                warnings.len(),
                1,
                "the entry that would not go has to be reported exactly once: {warnings:?}"
            );
            assert!(
                warnings[0].contains("blocked"),
                "the report has to name the directory to delete by hand: {warnings:?}"
            );
            assert!(
                warnings[0].contains("could not remove"),
                "the report has to say what failed: {warnings:?}"
            );
        } else {
            // An account that ignores a directory's own permission bits — root
            // on unix — removes the entry, so there is nothing to report. The
            // other two assertions above still hold, and this branch is
            // announced so a reader of the output is not told the reporting
            // half ran when it did not.
            eprintln!(
                "note: this account ignores permission bits, so the reported-failure half of \
                 regression_a_failed_tool_dir_removal_is_reported did not run"
            );
            assert!(
                warnings.is_empty(),
                "a sweep that removed every entry has nothing to report: {warnings:?}"
            );
        }
    }

    /// A retain pass leaves a payload alone while a live guard holds it, and
    /// removes it once nothing does.
    ///
    /// The `in_place` staging strategy executes a tool out of its provisioned
    /// directory, so the directory a step is running from is the directory a
    /// prune would delete. The provision cache's shared lock on the entry is the
    /// only signal that separates the two cases, and this is what says it is
    /// read: without it, a prune during a run removes bytes a step is executing.
    #[tokio::test]
    async fn a_prune_never_removes_a_payload_in_use() {
        let _serialized = crate::provision::SWEEP_STATE_LOCK.lock().await;
        let tools_dir = mediapm_utils::temp::output_dir().expect("tools dir");
        let cas = mediapm_cas::InMemoryCas::new();
        let hash = mediapm_cas::CasApi::put(&cas, bytes::Bytes::from_static(b"payload bytes"))
            .await
            .expect("cas put");
        let content_map = std::collections::BTreeMap::from([("linux/tool".to_string(), hash)]);
        let cache = crate::provision::ProvisionCache::new(
            tools_dir.path().to_path_buf(),
            std::sync::Arc::new(cas),
            None,
        );

        let guard = cache.materialize("in-use@hash", &content_map).await.expect("materialize");
        let entry_dir = tools_dir.path().join("in-use@hash");
        assert!(entry_dir.is_dir(), "the payload is materialized under its tool id");

        retain_only_tool_dirs(tools_dir.path().to_path_buf(), std::collections::HashSet::new())
            .await
            .expect("retain pass");
        assert!(entry_dir.is_dir(), "a retain pass must not remove a payload a live guard holds");

        drop(guard);
        retain_only_tool_dirs(tools_dir.path().to_path_buf(), std::collections::HashSet::new())
            .await
            .expect("retain pass");
        assert!(!entry_dir.exists(), "once nothing holds the entry, the same pass removes it");
    }
}

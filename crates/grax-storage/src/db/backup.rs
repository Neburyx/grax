//! Online backup of a live [`Database`].

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use super::maintenance::SchedulerPause;
use super::Database;
use crate::backup::{BackupCost, BackupLimits, BackupReport};
use crate::gate::WriterClass;
use crate::kv::lifecycle::{
    backup_store, backup_supported, BackupProbe, BackupStep, Bounds, DatabaseLifecycle,
    SelectedDatabaseLifecycle,
};
use crate::scheduler::gate::PauseWait;
use crate::tables::SCHEMA_VERSION;
use crate::StorageError;
use grax_core::{CancellationToken, Deadline};

/// This database's one backup in progress, released on every way out of the call.
struct BackupClaim<'a>(&'a AtomicBool);

impl<'a> BackupClaim<'a> {
    fn acquire(flag: &'a AtomicBool) -> Result<Self, StorageError> {
        match flag.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => Ok(Self(flag)),
            Err(_) => Err(StorageError::Busy {
                reason: "a backup of this database is already running".to_owned(),
            }),
        }
    }
}

impl Drop for BackupClaim<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl Database {
    /// [`backup_with`](Self::backup_with) under the default [`BackupLimits`]: a wait of thirty
    /// seconds, for the index scheduler's running tick and then for the write lane, and a total of
    /// one hour.
    pub fn backup(&self, destination: impl AsRef<Path>) -> Result<BackupReport, StorageError> {
        self.backup_with(destination, BackupLimits::default())
    }

    /// Writes a backup of this database into `destination`, a path that does not exist and whose
    /// parent does. The backup is a complete store: it opens as this database's lineage, holds
    /// exactly the commits up to the reported cut and none after, and can itself be copied with
    /// [`copy_database`](crate::copy_database) or removed with
    /// [`destroy_database`](crate::destroy_database).
    ///
    /// The cut is taken once the write lane is held, so a writer waits for the cut, the engine's
    /// checkpoint and the check of what it left; readers, open snapshots and cursors are not
    /// disturbed. The engine's call cannot be interrupted.
    ///
    /// The checkpoint is asked to flush first, so it holds every commit up to the cut; the engine
    /// may also include write-ahead-log files, which opening the backup replays. Table files are
    /// hard-linked when the destination is on the source's device, and every file is copied when
    /// it is not or when the filesystem reports that it cannot link; the lane stays held for the
    /// whole copy. The cut is read through a counted snapshot, so the call is refused with `Busy`,
    /// before anything is created, when `max_open_read_txns` snapshots are already open.
    ///
    /// Only one backup of a database runs at a time: a second is refused with `Busy`. The call
    /// then pauses the index scheduler until it returns, after publication or cleanup: no tick
    /// starts, the running tick's waits for the write lane are cancelled, and a segment or chunk
    /// already admitted finishes. The scheduler resumes when no backup or compaction holds it,
    /// unless the database is sealed. The call waits for that tick to end and then for the write
    /// lane as a foreground writer, both within `limits.lane_wait`, and the lane's own bound on
    /// queued writers still applies. The destination is examined only after the tick has ended.
    /// `limits.time_limit` is checked between the steps of the call; once spent, the call stops
    /// at the next step with [`StorageError::DeadlineExceeded`] and cleans up. A bound that has
    /// already passed refuses the call even when the lane is free. A limit too large to add to the
    /// clock is an I/O error.
    ///
    /// Before anything is created the call compares the free space of the destination's device
    /// (and of the source's, when the two differ) with an estimate of what the checkpoint
    /// writes, and refuses when it falls short. The estimate is not a bound: a filesystem that
    /// cannot hard-link makes the engine copy every file even on one device, and that is not
    /// seen beforehand; the engine's own full-device error is then the backstop.
    ///
    /// The report carries the size of the backup and a cost: how many of its files were
    /// linked and how many written, whether a new level-0 table appeared in the source during
    /// the checkpoint, and how long the call and its hold of the write lane took.
    ///
    /// On a database sealed for shutdown (see
    /// [`seal_for_shutdown`](Self::seal_for_shutdown)) the call is [`StorageError::Cancelled`],
    /// also while another backup runs. The seal does not stop a backup admitted before it, but one
    /// that waits for the write lane behind a compaction that keeps reads closed fails with
    /// [`StorageError::Busy`] and leaves nothing, unless its own limit or token ends it first.
    ///
    /// A destination that exists, or is created independently while the call runs, is preserved
    /// and the call fails. A failure the call handles before publication otherwise leaves no
    /// destination, apart from the exceptions the copy operation documents for a failed
    /// rollback. It removes the staging directory the call made beside it, unless the checkpoint
    /// left an entry the call did not establish as its own, or the directory could not be
    /// removed; then it is kept, and the error names it as `retained at <path>` when it still is
    /// the attempt's, and says the state of the path is unknown when that cannot be told. A kept
    /// directory may hold an openable store. A `.grax-copy-dir-*` or `.grax-destroy-*` directory
    /// is deleted by hand only after confirming its attempt is abandoned; an unlocked or absent
    /// `LOCK` alone is not enough. A full device is `NoSpace` when the cleanup succeeded and an
    /// I/O error naming the residue when not.
    ///
    /// Nothing holds the engine's table-file deletions off during the call; the cost report says
    /// what that does to its counts. On a platform without anchored directory operations the call
    /// is refused before anything is created. The call acts on paths by name between its checks,
    /// so a process of the same account that alters the staging directory, the destination or its
    /// parent while it runs can defeat them; see `spec/durability.md`.
    pub fn backup_with(
        &self,
        destination: impl AsRef<Path>,
        limits: BackupLimits,
    ) -> Result<BackupReport, StorageError> {
        self.backup_watched(
            destination.as_ref(),
            limits,
            &mut BackupProbe::default(),
            None,
        )
    }

    /// [`backup_with`](Self::backup_with) that `stop` can end before the destination is
    /// published. The token ends the waits for the index scheduler's running tick and then for the
    /// write lane, and is read wherever the time limit is checked; a cancelled call is
    /// [`StorageError::Cancelled`] and cleans up as a spent limit does. The engine's checkpoint is
    /// not interrupted.
    ///
    /// The last check comes just before publication begins, which validates the staging
    /// directory and renames it to the destination. Cancelling after that has no effect on the
    /// outcome: a backup that is published stays and is reported as a success.
    pub fn backup_with_cancel(
        &self,
        destination: impl AsRef<Path>,
        limits: BackupLimits,
        stop: &CancellationToken,
    ) -> Result<BackupReport, StorageError> {
        self.backup_watched(
            destination.as_ref(),
            limits,
            &mut BackupProbe::default(),
            Some(stop),
        )
    }

    /// [`backup_with`](Self::backup_with) with a probe that steers the free-space and time
    /// checks and records what the call reached. **Test seam.**
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn backup_probed(
        &self,
        destination: impl AsRef<Path>,
        limits: BackupLimits,
        probe: &mut BackupProbe,
    ) -> Result<BackupReport, StorageError> {
        self.backup_watched(destination.as_ref(), limits, probe, None)
    }

    /// [`backup_with_cancel`](Self::backup_with_cancel) with a probe. **Test seam.**
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn backup_probed_with_cancel(
        &self,
        destination: impl AsRef<Path>,
        limits: BackupLimits,
        probe: &mut BackupProbe,
        stop: &CancellationToken,
    ) -> Result<BackupReport, StorageError> {
        self.backup_watched(destination.as_ref(), limits, probe, Some(stop))
    }

    fn backup_watched(
        &self,
        destination: &Path,
        limits: BackupLimits,
        probe: &mut BackupProbe,
        stop: Option<&CancellationToken>,
    ) -> Result<BackupReport, StorageError> {
        if !backup_supported() {
            return Err(StorageError::Io(
                "safe anchored directory copy is unavailable on this platform".to_owned(),
            ));
        }
        let started = Instant::now();
        let mut bounds =
            Bounds::new(started, limits.lane_wait, limits.time_limit, probe)?.stopped_by(stop);
        bounds.reach(BackupStep::Entry)?;
        let claim = BackupClaim::acquire(&self.core.backup_claim);
        // Ahead of the claim's own refusal, which invites a retry. A claim taken is released.
        if self.core.txn_registry.sealed() {
            return Err(StorageError::Cancelled);
        }
        let _claim = claim?;
        // Ahead of the pause: inside a scheduler's own commit, the tick it waits for is the
        // caller's.
        self.core.gate.refuse_barred()?;
        // Held until the call returns, after publication or cleanup; declared after the claim,
        // so it ends first. The wait for the running tick shares the lane's deadline.
        let pause = SchedulerPause::take(&self.core);
        pause
            .wait(Some(bounds.lane_deadline()), stop)
            .map_err(|wait| match wait {
                PauseWait::Cancelled => StorageError::Cancelled,
                PauseWait::Expired => StorageError::DeadlineExceeded,
            })?;
        let outcome = backup_store(
            &self.core.owner,
            &self.core.path,
            destination,
            &mut bounds,
            |by| {
                let lane = self.core.gate.acquire(
                    WriterClass::Foreground,
                    stop,
                    Some(Deadline::at_instant(by)),
                )?;
                #[cfg(any(test, feature = "fault-injection"))]
                self.core.owner.pause_backup_for_test();
                Ok(lane)
            },
            || self.commit_seq(),
        )?;
        Ok(BackupReport {
            database_id: self.core.uuid,
            commit_seq: outcome.commit_seq,
            schema: SCHEMA_VERSION,
            engine: SelectedDatabaseLifecycle::ENGINE,
            size_bytes: outcome.size_bytes,
            cost: BackupCost {
                files_linked: outcome.files_linked,
                files_copied: outcome.files_copied,
                new_level0_file_observed: outcome.new_level0_file_observed,
                elapsed: started.elapsed(),
                lane_held: outcome.lane_held,
            },
        })
    }
}

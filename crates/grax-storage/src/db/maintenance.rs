//! Manual maintenance on a live database: admission, then the engine's flush and compaction.

use std::time::{Duration, Instant};

use grax_core::Deadline;

use crate::{
    gate::{GateError, LaneSeen, WritePermit, WriterClass},
    kv::{
        lifecycle::MaintenanceOutcome,
        owner::{DatabaseOwner, SelectedDatabaseOwner},
    },
    maintenance::{
        MaintenanceBusy, MaintenanceCause, MaintenanceError, MaintenanceLimits, Observed,
    },
    registry::MaintenanceHold,
    Database, StorageError,
};

/// What an admitted run holds. On every route out, reads are admitted again first, then the lane
/// is released, and the claim ends last: a writer woken by the release never meets a lingering
/// refusal, and a second run cannot claim while this one still holds the lane.
struct Admitted<'a> {
    permit: Option<WritePermit>,
    hold: MaintenanceHold<'a>,
    #[cfg(any(test, feature = "fault-injection"))]
    owner: &'a SelectedDatabaseOwner,
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        self.hold.reopen_reads();
        drop(self.permit.take());
        #[cfg(any(test, feature = "fault-injection"))]
        self.owner
            .pause_maintenance_for_test(crate::kv::fault::MaintenancePoint::AfterLaneRelease);
    }
}

impl Database {
    /// Flushes and compacts every family on the live database, with the default
    /// [`MaintenanceLimits`]. Refusals are [`StorageError::Busy`] with the same text as
    /// [`MaintenanceError`] gives.
    pub fn maintain(&self) -> Result<MaintenanceOutcome, StorageError> {
        Ok(self.maintain_with(MaintenanceLimits::default())?)
    }

    /// Flushes and compacts every family on the live database.
    ///
    /// Handles and clones may exist. The call claims the maintenance slot, then waits for the
    /// write lane, behind any queued writer, until `limits.drain_timeout` after the call began
    /// (a zero timeout takes the lane only if it is free at once). Reads stay admitted during
    /// that wait. Once the lane is held, new reads are refused until the call returns, and the
    /// call is refused if a read is already open. Read admission is restored before the lane is
    /// released, on every route out, including a panic. A refusal names the ages it saw. A bound too
    /// large to represent as a deadline means the wait for the lane has no limit.
    pub fn maintain_with(
        &self,
        limits: MaintenanceLimits,
    ) -> Result<MaintenanceOutcome, MaintenanceError> {
        self.maintain_admitted(limits, DatabaseOwner::maintain)
    }

    pub(super) fn maintain_admitted<T>(
        &self,
        limits: MaintenanceLimits,
        operation: impl FnOnce(&SelectedDatabaseOwner) -> Result<T, StorageError>,
    ) -> Result<T, MaintenanceError> {
        let started = Instant::now();
        let hold = self.core.txn_registry.begin_maintenance().map_err(|seen| {
            refused(
                MaintenanceCause::AlreadyRunning,
                Observed::NotExamined,
                seen.oldest_read_age,
            )
        })?;
        let mut lane = LaneSeen::default();
        let acquired = if limits.drain_timeout.is_zero() {
            self.core
                .gate
                .try_acquire(WriterClass::Foreground, &mut lane)
        } else {
            let deadline = started
                .checked_add(limits.drain_timeout)
                .map(Deadline::at_instant);
            self.core
                .gate
                .acquire_observed(WriterClass::Foreground, None, deadline, &mut lane)
        };
        let permit = acquired.map_err(|error| {
            let cause = match error {
                GateError::DeadlineExceeded => MaintenanceCause::WriterOutlivedBound,
                GateError::Busy { .. } => MaintenanceCause::WriteQueueFull,
                other => return MaintenanceError::Storage(other.into()),
            };
            let reads = self.core.txn_registry.view().oldest_read_age;
            refused(cause, Observed::from(lane.holder_age), reads)
        })?;
        let admitted = Admitted {
            permit: Some(permit),
            hold,
            #[cfg(any(test, feature = "fault-injection"))]
            owner: &self.core.owner,
        };
        let seen = admitted.hold.close_reads();
        if seen.open_reads > 0 {
            return Err(refused(
                MaintenanceCause::ReadsOpen,
                Observed::Absent,
                seen.oldest_read_age,
            ));
        }
        operation(&self.core.owner).map_err(MaintenanceError::Storage)
    }
}

fn refused(
    cause: MaintenanceCause,
    writer_age: Observed,
    oldest_read_age: Option<Duration>,
) -> MaintenanceError {
    MaintenanceError::Busy(MaintenanceBusy {
        cause,
        writer_age,
        oldest_read_age: Observed::from(oldest_read_age),
    })
}

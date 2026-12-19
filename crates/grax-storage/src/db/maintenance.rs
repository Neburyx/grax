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
    registry::{Drain, MaintenanceHold},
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
    /// call waits, against the same deadline and not a fresh one, for the reads already open to
    /// end; a zero timeout refuses an open read at once. A read that ends after the deadline does
    /// not count as drained, even if it ended before the lane was held. Read admission is restored
    /// before the lane is released, on every route out, including a panic. A refusal names the ages
    /// it saw. A bound too large to represent as a deadline means neither wait has a limit.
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
        let deadline = started.checked_add(limits.drain_timeout);
        let mut lane = LaneSeen::default();
        let acquired = if limits.drain_timeout.is_zero() {
            self.core
                .gate
                .try_acquire(WriterClass::Foreground, &mut lane)
        } else {
            self.core.gate.acquire_observed(
                WriterClass::Foreground,
                None,
                deadline.map(Deadline::at_instant),
                &mut lane,
            )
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
        #[cfg(any(test, feature = "fault-injection"))]
        admitted
            .owner
            .pause_maintenance_for_test(crate::kv::fault::MaintenancePoint::LaneHeld);
        let seen = admitted.hold.close_reads();
        #[cfg(any(test, feature = "fault-injection"))]
        admitted
            .owner
            .pause_maintenance_for_test(crate::kv::fault::MaintenancePoint::ReadsClosed);
        // A zero bound is decided by the reads the close counted. Any other bound is decided by the
        // registry against the deadline, even when no read is open now: the last one may have
        // ended after the deadline.
        let expired = if limits.drain_timeout.is_zero() {
            (seen.open_reads > 0).then_some(seen.oldest_read_age)
        } else {
            match admitted.hold.wait_reads_drained(deadline) {
                Drain::Drained => None,
                Drain::Expired { oldest_read_age } => Some(oldest_read_age),
            }
        };
        if let Some(oldest_read_age) = expired {
            return Err(refused(
                MaintenanceCause::ReadsOpen,
                Observed::Absent,
                oldest_read_age,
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

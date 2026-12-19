//! Manual maintenance on a live database: admission, then the engine's flush and compaction.

use std::time::Duration;

use crate::{
    gate::{GateError, LaneSeen, WritePermit, WriterClass},
    kv::{
        lifecycle::MaintenanceOutcome,
        owner::{DatabaseOwner, SelectedDatabaseOwner},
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
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        self.hold.reopen_reads();
        drop(self.permit.take());
    }
}

impl Database {
    /// Flushes and compacts every family on the live database.
    ///
    /// Handles and clones may exist. The call claims the maintenance slot, takes the write lane
    /// without waiting, then refuses new reads until it returns. It is refused with
    /// [`StorageError::Busy`], naming the ages it saw, when another run is in progress, a writer
    /// holds the lane or is queued, or a read is open. Reads are admitted again before the lane is
    /// released, on every route out, including a panic.
    pub fn maintain(&self) -> Result<MaintenanceOutcome, StorageError> {
        self.maintain_admitted(DatabaseOwner::maintain)
    }

    pub(super) fn maintain_admitted<T>(
        &self,
        operation: impl FnOnce(&SelectedDatabaseOwner) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let hold = self.core.txn_registry.begin_maintenance().map_err(|seen| {
            let read = age(seen.oldest_read_age);
            busy(
                "another maintenance run is in progress",
                "not examined",
                &read,
            )
        })?;
        let mut lane = LaneSeen::default();
        let permit = match self
            .core
            .gate
            .try_acquire(WriterClass::Foreground, &mut lane)
        {
            Ok(permit) => permit,
            Err(GateError::DeadlineExceeded) => {
                let what = if lane.holder_age.is_some() {
                    "a writer holds the write lane"
                } else if lane.queued {
                    "a writer is queued for the write lane"
                } else {
                    "the write lane was not free"
                };
                return Err(busy(what, &age(lane.holder_age), "not examined"));
            }
            Err(other) => return Err(other.into()),
        };
        let admitted = Admitted {
            permit: Some(permit),
            hold,
        };
        let seen = admitted.hold.close_reads();
        if seen.open_reads > 0 {
            return Err(busy("reads are open", "none", &age(seen.oldest_read_age)));
        }
        operation(&self.core.owner)
    }
}

fn age(age: Option<Duration>) -> String {
    age.map_or_else(|| "none".to_owned(), |age| format!("{age:?}"))
}

fn busy(what: &str, writer_age: &str, oldest_read_age: &str) -> StorageError {
    StorageError::Busy {
        reason: format!(
            "maintenance refused: {what} (writer age: {writer_age}, oldest read age: {oldest_read_age})"
        ),
    }
}

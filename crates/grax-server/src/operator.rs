//! The operation a hosted service runs on its database while serving it: one at a time, on a thread
//! of its own, and waited for by shutdown.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

use grax::{MaintenanceError, MaintenanceLimits, MaintenanceReport};
use tokio::sync::oneshot;

use crate::lifecycle::{isolate, WorkRegistration};
use crate::read_executor::{ActiveServiceGuardCell, DatabaseCell};

/// Why [`ExecutionService::compact`](crate::ExecutionService::compact) gave no report.
#[derive(Debug)]
#[non_exhaustive]
pub enum CompactionError {
    /// The service was started with [`ExecutionService::start`](crate::ExecutionService::start),
    /// which runs no operations.
    NotHosted,
    /// The service no longer admits work.
    ShuttingDown,
    /// Another operation is running.
    AlreadyRunning,
    /// No thread or work id was left to run it on.
    NotStarted,
    /// The run panicked.
    Panicked,
    /// Storage refused the run or failed it. A shutdown that cancels a run before it begins is a
    /// refusal; one that cancels it later is a report, not this.
    Refused(MaintenanceError),
}

impl fmt::Display for CompactionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotHosted => f.write_str("this service runs no operations"),
            Self::ShuttingDown => f.write_str("the service is shutting down"),
            Self::AlreadyRunning => f.write_str("another operation is running"),
            Self::NotStarted => f.write_str("the operation could not be started"),
            Self::Panicked => f.write_str("the operation panicked"),
            Self::Refused(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for CompactionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Refused(error) => error.source(),
            _ => None,
        }
    }
}

/// What the caller of a compaction is sent.
pub(crate) type Compacted = Result<MaintenanceReport, CompactionError>;

/// A test's one-time step inside the operator.
#[cfg(test)]
type Probe = Mutex<Option<Box<dyn FnOnce() + Send>>>;

/// The one slot for an operation.
///
/// Lock order: `slot` may be held while a database cell and its guard cell are locked. Nothing takes
/// it under either, or under the lifecycle lock, and the lifecycle lock is not taken under it.
#[derive(Default)]
pub(crate) struct Operator {
    slot: Mutex<Slot>,
    /// One joiner at a time, so that a second returns only once the thread has ended. Apart from
    /// `slot`, which the thread takes before it ends.
    joining: Mutex<()>,
    /// Runs in a request that has won its submission, before its thread is made.
    #[cfg(test)]
    pub(crate) before_spawn: Probe,
    /// Runs on the operation's thread, before the operation.
    #[cfg(test)]
    pub(crate) before_run: Probe,
    /// Runs on the operation's thread once it holds nothing of the service's and has sent.
    #[cfg(test)]
    pub(crate) before_end: Probe,
}

#[derive(Default)]
struct Slot {
    busy: bool,
    /// The last operation's thread, until it is joined. One replaced here had given up its share of
    /// the database before the slot was free.
    thread: Option<JoinHandle<()>>,
}

impl Operator {
    /// Start a compaction, cancelled by the token of `registration`, unless an operation is running.
    ///
    /// The caller holds a won submission until this returns, so whoever sees admission sealed finds
    /// the thread here.
    pub(crate) fn start_compaction(
        self: &Arc<Self>,
        cell: &DatabaseCell,
        guard: &ActiveServiceGuardCell,
        registration: WorkRegistration,
    ) -> Result<oneshot::Receiver<Compacted>, CompactionError> {
        #[cfg(test)]
        run_probe(&self.before_spawn);
        // Dropped after the slot lock, as its last share takes the lifecycle lock.
        let held = registration.clone();
        let (done, result) = oneshot::channel();
        let mut slot = self.lock();
        if slot.busy {
            return Err(CompactionError::AlreadyRunning);
        }
        let (db, share) = cell.acquire(guard).ok_or(CompactionError::ShuttingDown)?;
        let operator = Arc::clone(self);
        let thread = std::thread::Builder::new()
            .name("grax-operator".to_owned())
            .spawn(move || {
                let mut ran = None;
                // False if it unwound, which leaves `ran` empty.
                isolate(|| {
                    #[cfg(test)]
                    run_probe(&operator.before_run);
                    let stop = registration.cancellation();
                    ran = Some(db.maintain_with_cancel(MaintenanceLimits::default(), stop));
                });
                // The close needs the only handle, so these go before anyone can see this ended.
                drop(db);
                drop(share);
                // Free before the caller hears, so that its next request is admitted.
                operator.lock().busy = false;
                drop(registration);
                let ran = match ran {
                    Some(ran) => ran.map_err(CompactionError::Refused),
                    None => Err(CompactionError::Panicked),
                };
                // A caller that stopped waiting is not an error.
                drop(done.send(ran));
                #[cfg(test)]
                run_probe(&operator.before_end);
            });
        let started = thread.map(|thread| {
            slot.busy = true;
            slot.thread = Some(thread);
        });
        drop(slot);
        drop(held);
        started.map_err(|_| CompactionError::NotStarted)?;
        Ok(result)
    }

    /// Wait, without limit, for the thread of the last operation to end.
    pub(crate) fn join(&self) {
        let _one = self.joining.lock().unwrap_or_else(PoisonError::into_inner);
        let thread = self.lock().thread.take();
        if let Some(Err(payload)) = thread.map(JoinHandle::join) {
            // The caller was told. Its destructor may panic too.
            isolate(|| drop(payload));
        }
    }

    fn lock(&self) -> MutexGuard<'_, Slot> {
        self.slot.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
fn run_probe(probe: &Probe) {
    let probe = probe.lock().unwrap_or_else(PoisonError::into_inner).take();
    if let Some(probe) = probe {
        probe();
    }
}

//! The operation a hosted service runs on its database while serving it: one at a time, on a thread
//! of its own, and waited for by shutdown.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use grax::{
    CancellationToken, Database, MaintenanceEnd, MaintenanceError, MaintenanceLimits,
    MaintenanceReport,
};
use grax_core::ErrorCode;
use tokio::sync::oneshot;

use crate::lifecycle::{isolate, WorkRegistration};
use crate::metrics::operator::{OperatorMetrics, RequestOutcome};
use crate::panic_hook::{take_stashed_location, ExecutionUnitPanicGuard};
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

/// Why the operator started nothing.
#[derive(Clone, Copy)]
pub(crate) enum Unstarted {
    ShuttingDown,
    AlreadyRunning,
    NotStarted,
}

impl From<Unstarted> for CompactionError {
    fn from(unstarted: Unstarted) -> Self {
        match unstarted {
            Unstarted::ShuttingDown => Self::ShuttingDown,
            Unstarted::AlreadyRunning => Self::AlreadyRunning,
            Unstarted::NotStarted => Self::NotStarted,
        }
    }
}

/// An operation that was running when a hosted shutdown came to cancel it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct OperationAtShutdown {
    pub kind: OperationKind,
    /// From the cancellation until the operation had ended and let go of the database, or, if it
    /// had not ended ([`OperationOutcome::Unfinished`]), until the report was made. It includes a
    /// compaction's reading of the figures of its report. The time of the step which was under way,
    /// and could not be interrupted, is not measured on its own: a step of a compaction, or the
    /// engine's checkpoint for a backup, which copies every file when the root is on another device.
    pub waited: Duration,
    pub outcome: OperationOutcome,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum OperationKind {
    Compaction,
    Backup,
}

impl OperationKind {
    /// As the log and the metrics name it.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Compaction => "compaction",
            Self::Backup => "backup",
        }
    }
}

/// How an operation that shutdown cancelled ended, as of when the report was made.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum OperationOutcome {
    /// It ran to its own end: a compaction's passes left nothing more to change, or reached their
    /// limit; a backup was made.
    Completed,
    /// The cancellation ended it early: a compaction with a report, a backup with none.
    Stopped,
    /// It ended with no report: storage refused or failed it, or a compaction was cancelled before
    /// it began.
    Refused,
    Panicked,
    /// It had not ended.
    Unfinished,
}

/// What an operation gives: what its caller is sent, how shutdown and the metrics count its end,
/// and the code of the error it ended with, if it has one.
pub(crate) type Ran<T> = (T, OperationOutcome, RequestOutcome, Option<ErrorCode>);

/// What the caller of a compaction is sent: nothing in it if the run panicked.
pub(crate) type Compacted = Option<Result<MaintenanceReport, MaintenanceError>>;

/// A test's one-time step inside the operator.
#[cfg(test)]
type Probe = Mutex<Option<Box<dyn FnOnce() + Send>>>;

/// The one slot for an operation.
///
/// Lock order: `slot` may be held while a database cell and its guard cell are locked, and while the
/// lock of `metrics` is taken. Nothing takes it under any of those, or under the lifecycle lock, and
/// the lifecycle lock is not taken under it.
#[derive(Default)]
pub(crate) struct Operator {
    slot: Mutex<Slot>,
    /// One joiner at a time, so that a second returns only once the thread has ended. Apart from
    /// `slot`, which the thread takes before it ends.
    joining: Mutex<()>,
    /// A run is recorded here under `slot`, so that the next cannot be recorded before it.
    pub(crate) metrics: OperatorMetrics,
    /// Runs in a request that has won its submission, before its thread is made.
    #[cfg(test)]
    pub(crate) before_spawn: Probe,
    /// Runs on the operation's thread, before the operation.
    #[cfg(test)]
    pub(crate) before_run: Probe,
    /// A time limit for a backup in place of storage's own.
    #[cfg(test)]
    pub(crate) backup_time_limit: Mutex<Option<std::time::Duration>>,
    /// Runs on a joining thread once it has taken the operation's thread, before it waits for it.
    #[cfg(test)]
    pub(crate) before_join: Probe,
    /// Runs on the operation's thread once it holds nothing of the service's and has sent.
    #[cfg(test)]
    pub(crate) before_end: Probe,
}

#[derive(Default)]
struct Slot {
    /// The operation that holds the slot.
    running: Option<OperationKind>,
    /// The last operation's thread, until it is joined. One replaced here had given up its share of
    /// the database before the slot was free.
    thread: Option<JoinHandle<()>>,
    /// Set once, if shutdown found an operation running. None starts after that.
    cancelled: Option<Cancelled>,
}

/// When shutdown cancelled the running operation, and when and how that ended.
#[derive(Clone, Copy)]
struct Cancelled {
    kind: OperationKind,
    at: Instant,
    ended: Option<(Instant, OperationOutcome)>,
}

impl Operator {
    /// Start a compaction. See [`Operator::start`].
    pub(crate) fn start_compaction(
        self: &Arc<Self>,
        cell: &DatabaseCell,
        guard: &ActiveServiceGuardCell,
        registration: WorkRegistration,
    ) -> Result<oneshot::Receiver<Compacted>, Unstarted> {
        let compact = |database: &Database, stop: &CancellationToken| {
            let ran = database.maintain_with_cancel(MaintenanceLimits::default(), stop);
            let outcome = match &ran {
                Ok(report) => match report.end {
                    MaintenanceEnd::Completed(_) => OperationOutcome::Completed,
                    _ => OperationOutcome::Stopped,
                },
                Err(_) => OperationOutcome::Refused,
            };
            let counted = RequestOutcome::of_compaction(&ran);
            let code = compaction_code(&ran);
            (ran, outcome, counted, code)
        };
        self.start(
            OperationKind::Compaction,
            cell,
            guard,
            registration,
            compact,
        )
    }

    /// Run `operation` on a thread of its own, cancelled by the token of `registration`, unless an
    /// operation is running. The receiver is sent what it gave, or `None` if it panicked. A run is
    /// counted here; a request refused here is for the caller to count. How it ended is logged
    /// after the receiver is sent, and shutdown waits for that too.
    ///
    /// The caller holds a won submission until this returns, so whoever sees admission sealed finds
    /// the thread here.
    pub(crate) fn start<T: Send + 'static>(
        self: &Arc<Self>,
        kind: OperationKind,
        cell: &DatabaseCell,
        guard: &ActiveServiceGuardCell,
        registration: WorkRegistration,
        operation: impl FnOnce(&Database, &CancellationToken) -> Ran<T> + Send + 'static,
    ) -> Result<oneshot::Receiver<Option<T>>, Unstarted> {
        #[cfg(test)]
        run_probe(&self.before_spawn);
        // Dropped after the slot lock, as its last share takes the lifecycle lock.
        let held = registration.clone();
        let (done, result) = oneshot::channel();
        let mut slot = self.lock();
        if slot.running.is_some() {
            return Err(Unstarted::AlreadyRunning);
        }
        let (db, share) = cell.acquire(guard).ok_or(Unstarted::ShuttingDown)?;
        let operator = Arc::clone(self);
        let taken = Instant::now();
        let thread = std::thread::Builder::new()
            .name("grax-operator".to_owned())
            .spawn(move || {
                // The hook says nothing of a panic under this guard: it is contained here, and
                // no panic of a server thread.
                let guard = ExecutionUnitPanicGuard::new();
                let mut ran = None;
                // False if it unwound, which leaves `ran` empty.
                let ran_clean = isolate(|| {
                    #[cfg(test)]
                    run_probe(&operator.before_run);
                    let stop = registration.cancellation();
                    ran = Some(operation(&db, stop));
                });
                let (ran, outcome, counted, code) = match ran {
                    Some((ran, outcome, counted, code)) => (Some(ran), outcome, counted, code),
                    None => (
                        None,
                        OperationOutcome::Panicked,
                        RequestOutcome::Failed,
                        None,
                    ),
                };
                // A panic has its own warning.
                let warn = ran.is_some() && failed_backup(kind, counted);
                // The close needs the only handle, so these go before anyone can see this ended.
                // A panic in either is contained, so that the end is still recorded.
                let released = isolate(move || drop((db, share)));
                drop(guard);
                // Taken on every path, so that none is left for a later panic to be reported with.
                let location = take_stashed_location();
                // Free before the caller hears, so that its next request is admitted, and before
                // the event, whose subscriber may be slow.
                operator.end(kind, outcome, counted, taken);
                if !(ran_clean && released) {
                    let error_kind = if ran_clean {
                        "release_panicked"
                    } else {
                        "operation_panicked"
                    };
                    log_panic(kind, error_kind, location.as_deref().unwrap_or(""));
                }
                // A caller that stopped waiting is not an error.
                drop(done.send(ran));
                // The registration is held until the line is out, so a subscriber that blocks
                // delays shutdown, and nothing else.
                log_end(kind, counted, code, warn);
                drop(registration);
                #[cfg(test)]
                run_probe(&operator.before_end);
            });
        let started = thread.map(|thread| {
            slot.running = Some(kind);
            slot.thread = Some(thread);
            // The thread cannot record its end before this: that takes `slot`.
            self.metrics.started(kind);
        });
        drop(slot);
        drop(held);
        started.map_err(|_| Unstarted::NotStarted)?;
        Ok(result)
    }

    /// Free the slot, count the run which took it at `taken`, and record the end of an operation
    /// that shutdown cancelled.
    fn end(
        &self,
        kind: OperationKind,
        outcome: OperationOutcome,
        counted: RequestOutcome,
        taken: Instant,
    ) {
        let mut slot = self.lock();
        slot.running = None;
        self.metrics.ended(kind, counted, taken.elapsed());
        if let Some(cancelled) = &mut slot.cancelled {
            cancelled.ended = Some((Instant::now(), outcome));
        }
    }

    /// Note that shutdown is about to cancel the running operation, if there is one.
    pub(crate) fn note_cancellation(&self) {
        let mut slot = self.lock();
        if let Some(kind) = slot.running {
            slot.cancelled.get_or_insert(Cancelled {
                kind,
                at: Instant::now(),
                ended: None,
            });
        }
    }

    /// The operation [`Operator::note_cancellation`] found, as it stands now.
    pub(crate) fn at_shutdown(&self) -> Option<OperationAtShutdown> {
        let cancelled = self.lock().cancelled?;
        let (ended, outcome) = cancelled
            .ended
            .unwrap_or_else(|| (Instant::now(), OperationOutcome::Unfinished));
        Some(OperationAtShutdown {
            kind: cancelled.kind,
            waited: ended.saturating_duration_since(cancelled.at),
            outcome,
        })
    }

    /// Wait, without limit, for the thread of the last operation to end.
    pub(crate) fn join(&self) {
        let _one = self.joining.lock().unwrap_or_else(PoisonError::into_inner);
        let thread = self.lock().thread.take();
        #[cfg(test)]
        if thread.is_some() {
            run_probe(&self.before_join);
        }
        if let Some(Err(payload)) = thread.map(JoinHandle::join) {
            // The caller was told. Its destructor may panic too.
            isolate(|| drop(payload));
        }
    }

    fn lock(&self) -> MutexGuard<'_, Slot> {
        self.slot.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Log a contained panic of an operation, without its payload. The subscriber may be another
/// program's and may panic, which is contained too.
fn log_panic(kind: OperationKind, error_kind: &str, location: &str) {
    let _guard = ExecutionUnitPanicGuard::new();
    isolate(|| {
        tracing::warn!(
            target: "grax_server::operation",
            operation = kind.name(),
            error_kind,
            panic_location = location,
        );
    });
    let _ = take_stashed_location();
}

/// The code of the error a compaction ended with. A refusal as busy has none.
fn compaction_code(ran: &Result<MaintenanceReport, MaintenanceError>) -> Option<ErrorCode> {
    match ran {
        Err(MaintenanceError::Storage(error)) => Some(error.code()),
        _ => None,
    }
}

/// Whether an end is a backup that failed, the one end which is warned of.
fn failed_backup(kind: OperationKind, counted: RequestOutcome) -> bool {
    matches!(kind, OperationKind::Backup)
        && matches!(counted, RequestOutcome::Failed | RequestOutcome::Busy)
}

/// Log how an operation ended: fixed words and a code, never an error's text, which may hold a
/// path. A panic of the subscriber is contained.
fn log_end(kind: OperationKind, counted: RequestOutcome, code: Option<ErrorCode>, warn: bool) {
    let _guard = ExecutionUnitPanicGuard::new();
    isolate(|| {
        let operation = kind.name();
        let outcome = counted.label();
        let code = code.map(tracing::field::debug);
        if warn {
            tracing::warn!(target: "grax_server::operation", operation, outcome, code);
        } else {
            tracing::info!(target: "grax_server::operation", operation, outcome, code);
        }
    });
    let _ = take_stashed_location();
}

#[cfg(test)]
fn run_probe(probe: &Probe) {
    let probe = probe.lock().unwrap_or_else(PoisonError::into_inner).take();
    if let Some(probe) = probe {
        probe();
    }
}

#[cfg(test)]
mod tests;

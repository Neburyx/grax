//! Manual maintenance on a live database: admission, then the engine's flush and compaction.

use std::sync::{PoisonError, Weak};
use std::time::{Duration, Instant};

use grax_core::{CancellationToken, Deadline};

use crate::{
    gate::{GateError, LaneSeen, WriteGate, WritePermit, WriterClass},
    kv::{
        lifecycle::MaintenanceOutcome,
        owner::{DatabaseOwner, RunEnd, RunStage, SelectedDatabaseOwner},
    },
    maintenance::{
        CancellationBoundary, MaintenanceBusy, MaintenanceCause, MaintenanceEnd, MaintenanceError,
        MaintenanceLimits, MaintenanceReport, MaintenanceStage, Observed, StoppedAt,
    },
    registry::{ClaimRefused, Drain, MaintenanceHold},
    scheduler::gate::PauseWait,
    Database, EffectsSink, StorageError,
};

use super::DatabaseInner;

/// A pause of the database's index scheduler, ended on drop.
pub(super) struct SchedulerPause<'a>(&'a DatabaseInner);

impl<'a> SchedulerPause<'a> {
    /// Asks for the pause, which cancels the running tick's waits; [`Self::wait`] for it to end.
    pub(super) fn take(core: &'a DatabaseInner) -> Self {
        core.scheduler_gate.hold();
        Self(core)
    }

    pub(super) fn wait(
        &self,
        deadline: Option<Instant>,
        stop: Option<&CancellationToken>,
    ) -> Result<(), PauseWait> {
        self.0.scheduler_gate.wait_idle(deadline, stop)
    }
}

impl Drop for SchedulerPause<'_> {
    fn drop(&mut self) {
        if !self.0.scheduler_gate.release() {
            return;
        }
        let hook = self
            .0
            .scheduler_hook
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(scheduler) = hook.as_ref().and_then(Weak::upgrade) {
            scheduler.resume();
        }
    }
}

/// The effects sink quiesced, resumed on drop. The calling thread may not write from inside
/// either call: the run holds the lane it would wait for.
struct SinkQuiesced<'a> {
    sink: &'a dyn EffectsSink,
    gate: &'a WriteGate,
}

impl<'a> SinkQuiesced<'a> {
    fn new(sink: &'a dyn EffectsSink, gate: &'a WriteGate) -> Self {
        let _barred = gate.bar_current_thread();
        sink.quiesce();
        Self { sink, gate }
    }
}

impl Drop for SinkQuiesced<'_> {
    fn drop(&mut self) {
        let _barred = self.gate.bar_current_thread();
        self.sink.resume();
    }
}

/// What an admitted run holds. On every route out, reads are admitted again first (unless the
/// database is sealed and they were already refused), then the effects sink is resumed, the lane is
/// released, the scheduler resumes, and the claim ends last: a writer woken by the release never
/// meets a lingering refusal or a quiesced sink, and a second run cannot claim while this one still
/// holds the lane.
struct Admitted<'a> {
    sink: Option<SinkQuiesced<'a>>,
    permit: Option<WritePermit>,
    _pause: SchedulerPause<'a>,
    hold: MaintenanceHold<'a>,
    #[cfg(any(test, feature = "fault-injection"))]
    owner: &'a SelectedDatabaseOwner,
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        self.hold.reopen_reads();
        drop(self.sink.take());
        drop(self.permit.take());
        #[cfg(any(test, feature = "fault-injection"))]
        self.owner
            .pause_maintenance_for_test(crate::kv::fault::MaintenancePoint::AfterLaneRelease);
    }
}

impl Database {
    /// Flushes and compacts every family on the live database, with the default
    /// [`MaintenanceLimits`], and returns only how the run ended; it reads none of the figures a
    /// [`MaintenanceReport`] carries. Refusals are [`StorageError::Busy`] with the same text as
    /// [`MaintenanceError`] gives; a governor that cannot take the waiter charge refuses with its
    /// typed resource error instead, as `maintain_with` does. The effects sink is quiesced and
    /// resumed as it does.
    ///
    /// [`MaintenanceOutcome::AlreadyAtFixedPoint`] says that the run's first pass found the table
    /// files as it left them. A run whose first pass changed them reports `WorkPerformed`, even if
    /// a later pass of the same run found nothing more to do. It is not a proof that nothing was
    /// left to compact. Reading a measurement, reading the commit sequence or opening and dropping
    /// a read can each leave one more round of work, so after a run that did work, expect at most
    /// one more that does, and `AlreadyAtFixedPoint` within three runs of the first; with nothing
    /// in between it then holds on every run.
    pub fn maintain(&self) -> Result<MaintenanceOutcome, StorageError> {
        Ok(
            self.maintain_admitted(MaintenanceLimits::default(), |owner, _| {
                DatabaseOwner::maintain(owner)
            })?,
        )
    }

    /// Marks the database as shutting down. There is no way back before a new open, and clones
    /// share the mark. The call waits for nothing and writes nothing, and by itself refuses no
    /// read and no write.
    ///
    /// From then on no index-scheduler tick starts, whichever scheduler asks; a tick in progress
    /// is not cancelled, and `begin_shutdown` still ends a scheduler. A new compaction or backup
    /// is [`StorageError::Cancelled`], also while one is running.
    ///
    /// A compaction already past its claim ends with `Cancelled` when it reaches the point of
    /// refusing reads, unless its own bound, a full queue or a resource refusal ends it first
    /// with that error. The seal ends no wait; the caller's token does. A compaction that has
    /// already refused reads keeps them closed after it ends, however it ends: they are
    /// [`StorageError::Busy`] until a new open. It releases the write lane, so queued writers
    /// proceed. A backup admitted before the seal that waits for the lane behind it then fails
    /// with `Busy` and leaves nothing, unless its own limit or token ends it first. Nothing else
    /// that was already admitted is stopped.
    pub fn seal_for_shutdown(&self) {
        // The gate first: a run that ends between the two still reopens its reads, and no tick
        // starts against them. The other way round, reads could stay closed while one could.
        self.core.scheduler_gate.seal();
        self.core.txn_registry.seal();
    }

    /// Flushes and compacts every family on the live database.
    ///
    /// Handles and clones may exist. The call claims the maintenance slot, then pauses the index
    /// scheduler: no tick starts until the call is over, the running tick's waits for the write
    /// lane are cancelled, and a segment or chunk it has already been admitted for finishes. The
    /// wait for that tick shares the deadline below and is refused with
    /// [`MaintenanceCause::SchedulerOutlivedBound`] when it runs out (a zero timeout refuses a
    /// running tick at once). This call's pause ends on every route out; the scheduler resumes when
    /// no other pause is held, unless the database is sealed. Then the call waits for the write
    /// lane, behind any queued writer, until `limits.drain_timeout` after the call began (a zero
    /// timeout takes the lane only if it is free at once). Reads stay admitted during that wait.
    /// Once the lane is held, the effects sink is quiesced (see [`EffectsSink::quiesce`]) and new
    /// reads are refused until the run is over, and the call waits, against the same deadline and
    /// not a fresh one, for the reads already open to end; a zero timeout refuses an open read at
    /// once. A read that ends after the deadline does not count as drained, even if it ended before
    /// the lane was held. On every route out, including a panic, reads are admitted again first
    /// (unless the database is sealed), then the sink is resumed and the lane released, and the
    /// maintenance claim ends last: a reader or writer woken by the release finds no refusal, and a
    /// second run cannot claim before the lane is free. On a database sealed for shutdown (see
    /// [`seal_for_shutdown`](Self::seal_for_shutdown)) the call is [`StorageError::Cancelled`], and
    /// reads it has already refused stay refused. A refusal by the bounds above is
    /// [`MaintenanceError::Busy`] and names the ages it saw; a governor that cannot take the waiter
    /// charge is refused with its typed resource error instead. A bound too large to represent as a
    /// deadline means neither wait has a limit.
    ///
    /// A run that ends returns a [`MaintenanceReport`]. Its figures are read before the lane is
    /// handed back, and both of its times are counted from the instant the call began, which is also
    /// the start of the deadline. A figure that cannot be read is an error in the report, not in
    /// the call. A flush or compaction that fails is an error and no report.
    ///
    /// A step that fails with corruption, a full device or a background failure also makes the
    /// store refuse writes until a new open (see [`write_refusal`](Self::write_refusal)); a store
    /// that already refuses writes is not refused maintenance for that.
    pub fn maintain_with(
        &self,
        limits: MaintenanceLimits,
    ) -> Result<MaintenanceReport, MaintenanceError> {
        self.maintain_reported(limits, None)
    }

    /// [`maintain_with`](Self::maintain_with) that `stop` can end. Before the run begins the token
    /// is read at entry, in the wait for the scheduler, in the wait for the write lane, once the
    /// lane is held, in the wait for the open reads and once they have drained; a cancelled call is
    /// [`StorageError::Cancelled`] and holds nothing, unless the database was sealed after it
    /// refused reads. Cancelling ends any of these waits at once, without a time bound too. Once
    /// the run has begun the token is read before each engine step, never inside one: the step in
    /// hand finishes, no later one starts and the call returns a report whose end is
    /// [`MaintenanceEnd::Stopped`], as for a run limit.
    pub fn maintain_with_cancel(
        &self,
        limits: MaintenanceLimits,
        stop: &CancellationToken,
    ) -> Result<MaintenanceReport, MaintenanceError> {
        self.maintain_reported(limits, Some(stop))
    }

    fn maintain_reported(
        &self,
        limits: MaintenanceLimits,
        stop: Option<&CancellationToken>,
    ) -> Result<MaintenanceReport, MaintenanceError> {
        self.maintain_admitted_until(limits, stop, |owner, entered| {
            // One instant ends admission: the wait is counted up to it and the run limit from it. A
            // limit too large to add to the clock is no limit.
            let admitted_at = Instant::now();
            let waited = admitted_at.duration_since(entered);
            let limit = limits
                .run_limit
                .and_then(|run_limit| admitted_at.checked_add(run_limit));
            let end = owner.maintain_until(limit, stop)?.into();
            let figures = owner.maintenance_figures(&self.core.path);
            Ok(MaintenanceReport {
                end,
                waited,
                duration: entered.elapsed(),
                reclaimable_estimate: figures.reclaimable_estimate,
                pending_compaction: figures.pending_compaction,
                disk_headroom: figures.disk_headroom,
                cancellation: CancellationBoundary::BeforeEachStep,
            })
        })
    }

    /// Runs `hook` once, on the thread of the next run whose wait for the open reads ends drained,
    /// before that run goes on. **Test seam.**
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn on_next_read_drain_for_test(&self, hook: impl FnOnce() + Send + 'static) {
        self.core.txn_registry.set_drain_hook(Box::new(hook));
    }

    pub(super) fn maintain_admitted<T>(
        &self,
        limits: MaintenanceLimits,
        operation: impl FnOnce(&SelectedDatabaseOwner, Instant) -> Result<T, StorageError>,
    ) -> Result<T, MaintenanceError> {
        self.maintain_admitted_until(limits, None, operation)
    }

    fn maintain_admitted_until<T>(
        &self,
        limits: MaintenanceLimits,
        stop: Option<&CancellationToken>,
        operation: impl FnOnce(&SelectedDatabaseOwner, Instant) -> Result<T, StorageError>,
    ) -> Result<T, MaintenanceError> {
        let started = Instant::now();
        check(stop)?;
        let hold = self
            .core
            .txn_registry
            .begin_maintenance()
            .map_err(|refusal| match refusal {
                ClaimRefused::Sealed => cancelled(),
                ClaimRefused::Claimed(seen) => refused(
                    MaintenanceCause::AlreadyRunning,
                    Observed::NotExamined,
                    seen.oldest_read_age,
                ),
            })?;
        let deadline = started.checked_add(limits.drain_timeout);
        // Ahead of the pause: inside a scheduler's own commit, the tick it waits for is the
        // caller's. After the claim, so that a run's own sink still hears of the run.
        self.core
            .gate
            .refuse_barred()
            .map_err(|error| MaintenanceError::Storage(error.into()))?;
        // Before the lane, which a tick's segment may be queued for. Dropped before the claim.
        let pause = SchedulerPause::take(&self.core);
        pause.wait(deadline, stop).map_err(|wait| match wait {
            PauseWait::Cancelled => cancelled(),
            PauseWait::Expired => refused(
                MaintenanceCause::SchedulerOutlivedBound,
                Observed::NotExamined,
                self.core.txn_registry.view().oldest_read_age,
            ),
        })?;
        let mut lane = LaneSeen::default();
        let acquired = if limits.drain_timeout.is_zero() {
            self.core
                .gate
                .try_acquire(WriterClass::Foreground, &mut lane)
        } else {
            self.core.gate.acquire_observed(
                WriterClass::Foreground,
                stop,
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
        // Before `Admitted` is built: if the call panics, the lane, the pause and the claim are
        // still let go.
        let sink = SinkQuiesced::new(self.core.effects_sink.as_ref(), &self.core.gate);
        let admitted = Admitted {
            sink: Some(sink),
            permit: Some(permit),
            _pause: pause,
            hold,
            #[cfg(any(test, feature = "fault-injection"))]
            owner: &self.core.owner,
        };
        #[cfg(any(test, feature = "fault-injection"))]
        admitted
            .owner
            .pause_maintenance_for_test(crate::kv::fault::MaintenancePoint::LaneHeld);
        check(stop)?;
        let Some(seen) = admitted.hold.close_reads() else {
            return Err(cancelled());
        };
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
            match admitted.hold.wait_reads_drained(deadline, stop) {
                Drain::Drained => {
                    #[cfg(any(test, feature = "fault-injection"))]
                    self.core.txn_registry.run_drain_hook();
                    None
                }
                Drain::Cancelled => return Err(cancelled()),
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
        check(stop)?;
        operation(&self.core.owner, started).map_err(MaintenanceError::Storage)
    }
}

impl From<RunEnd> for MaintenanceEnd {
    fn from(end: RunEnd) -> Self {
        match end {
            RunEnd::Completed(outcome) => Self::Completed(outcome),
            RunEnd::Stopped(stop) => Self::Stopped {
                at: StoppedAt {
                    pass: stop.pass,
                    family: stop.family.descriptor().name,
                    stage: match stop.stage {
                        RunStage::Flush => MaintenanceStage::Flush,
                        RunStage::Compaction => MaintenanceStage::Compaction,
                    },
                },
                files_changed: stop.files_changed,
            },
        }
    }
}

fn cancelled() -> MaintenanceError {
    MaintenanceError::Storage(StorageError::Cancelled)
}

fn check(stop: Option<&CancellationToken>) -> Result<(), MaintenanceError> {
    if stop.is_some_and(CancellationToken::is_cancelled) {
        return Err(cancelled());
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use crate::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, Instant};

    /// The gate is marked before the registry. The other way round, a run ending between the two
    /// marks would let a tick start against reads it left closed.
    #[test]
    fn a_shutdown_seals_the_scheduler_before_the_reads() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("seal-order").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let gate = &db.core.scheduler_gate;
        let turned_away = || {
            matches!(
                gate.enter(1, &AtomicBool::new(false)),
                crate::scheduler::gate::Entry::Paused
            )
        };
        std::thread::scope(|scope| {
            let registry = db.core.txn_registry.lock_for_test();
            let seal = scope.spawn(|| db.seal_for_shutdown());
            let watchdog = Instant::now() + Duration::from_secs(10);
            let mut sealed = turned_away();
            while !sealed && Instant::now() < watchdog {
                std::thread::yield_now();
                sealed = turned_away();
            }
            drop(registry);
            seal.join().unwrap();
            assert!(
                sealed,
                "the scheduler was not sealed while the reads could not be"
            );
        });
    }
}

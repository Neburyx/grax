//! Explicit close of a [`Database`].

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::Database;
use crate::kv::owner::{DatabaseOwner, WaitFailure};
use crate::shutdown::{
    Alive, CloseCause, CloseError, CloseLimits, CloseReport, CloseStep, NATIVE_WAIT_CEILING_MICROS,
};
use crate::StorageError;

/// Whether the engine's waits can take `limit`: up to and including the ceiling.
fn within_ceiling(limit: Duration) -> bool {
    limit.as_micros() <= NATIVE_WAIT_CEILING_MICROS
}

/// The deadline a limit makes when the call began, or why it cannot be used.
fn deadline(started: Instant, limit: Duration) -> Result<Instant, StorageError> {
    if !within_ceiling(limit) {
        return Err(StorageError::Io(
            "close limit not representable: too long".to_owned(),
        ));
    }
    started
        .checked_add(limit)
        .ok_or_else(|| StorageError::Io("close limit not representable: past the clock".to_owned()))
}

/// The microseconds the engine may wait when `remaining` is left, or `None` when less than one is.
/// Zero is never returned: the engine reads it as a wait without end. A value past the ceiling is
/// held to it, though `remaining` never exceeds the validated limit.
fn native_wait_micros(remaining: Duration) -> Option<u64> {
    let micros = remaining.as_micros().min(NATIVE_WAIT_CEILING_MICROS);
    u64::try_from(micros).ok().filter(|micros| *micros > 0)
}

impl Database {
    /// Whether the limit is still open before `step`. A refusal names the step. A test can spend
    /// the limit at a step, whatever the clock says.
    fn within_limit(&self, deadline: Instant, step: CloseStep) -> Result<(), CloseCause> {
        #[cfg(any(test, feature = "fault-injection"))]
        let spent = self.core.owner.take_close_expiry(step) || Instant::now() >= deadline;
        #[cfg(not(any(test, feature = "fault-injection")))]
        let spent = Instant::now() >= deadline;
        if spent {
            Err(CloseCause::LimitSpent(step))
        } else {
            Ok(())
        }
    }

    /// Waits for the engine's outstanding flush and compaction jobs for the time left of the limit.
    fn wait_for_jobs(&self, deadline: Instant) -> Result<(), CloseCause> {
        let step = CloseStep::WaitBackground;
        let remaining = deadline.saturating_duration_since(Instant::now());
        let Some(wait) = native_wait_micros(remaining) else {
            return Err(CloseCause::LimitSpent(step));
        };
        self.core
            .owner
            .wait_background(wait)
            .map_err(|failure| match failure {
                WaitFailure::TimedOut => CloseCause::LimitSpent(step),
                WaitFailure::Other(error) => CloseCause::Storage { step, error },
            })
    }

    /// [`close_with`](Self::close_with) under the default [`CloseLimits`]: thirty seconds.
    pub fn close(self) -> Result<CloseReport, CloseError> {
        self.close_with(CloseLimits::default())
    }

    /// Closes the database, releasing its path for another open in this process.
    ///
    /// A close needs the last handle. It is refused, returning this handle usable and unchanged,
    /// while any clone, snapshot, unfinished cursor or index scheduler holds a share, while a write
    /// transaction is registered (a leaked one stays registered), and when the time limit has
    /// already passed. Nothing waits for a holder to finish. The refusal names what it saw; see
    /// [`Alive`]. A refused close changes nothing, and neither does it release a share any holder
    /// keeps.
    ///
    /// When nothing holds the database the close goes on in steps, each of which can still refuse
    /// and return the handle. A storage failure at a step can leave that handle refusing every write
    /// until a new open (see [`write_refusal`](Self::write_refusal)); dropping it frees the path. The
    /// steps are: the sync of the write-ahead log; the request for one flush of everything held in
    /// memory to the table files; then the wait for the engine's outstanding flush and compaction
    /// jobs, that flush among them. The jobs already outstanding are also waited for before the
    /// request, so that no write stall refuses it or holds it back. Each wait is given the time
    /// left of the limit. A wait that runs out of time is a spent limit at
    /// [`CloseStep::WaitBackground`], any other failure is that step's error, which includes a
    /// failed flush and paused background work. The log is synced before the flush is
    /// asked for, so a flush that fails or does not finish loses nothing: the next open replays
    /// the log. After a flush error the returned handle can refuse writes. Destroying a handle
    /// never starts a flush, after such a failure or without any close. It does wait, with no
    /// bound, for any job still running: after a spent limit, dropping the returned handle blocks
    /// for as long as that job is stuck in a file operation. A normal process exit can wait the
    /// same way, since the engine joins its worker threads then. No acknowledged commit is at
    /// risk, and killing such a process loses none; as with any kill, see section 2 of
    /// `spec/durability.md`. Then the free bytes of
    /// the disk are read, after a limit check of their own. The reading is informational: a
    /// reading that fails or is unavailable is a field of the report and never refuses the close.
    /// The limit is checked a last time. After that nothing can refuse: the handle is destroyed, which closes the engine and
    /// then releases the path, as dropping the last handle always has. The report's `elapsed`
    /// includes that destruction, which is not interrupted and not bounded by the limit. A step that
    /// has begun is not interrupted either, so a close can overrun the limit by one step. A limit
    /// that is too long to add to the clock, or above the longest the engine's waits can take, is
    /// refused as an I/O error. A close reads no commit sequence.
    pub fn close_with(mut self, limits: CloseLimits) -> Result<CloseReport, CloseError> {
        let started = Instant::now();
        let limit = limits.time_limit;
        let refuse = |database: Database, cause: CloseCause| CloseError {
            cause,
            elapsed: started.elapsed(),
            limit,
            database,
        };
        let deadline = match deadline(started, limit) {
            Ok(deadline) => deadline,
            Err(error) => {
                let cause = CloseCause::Storage {
                    step: CloseStep::Entry,
                    error,
                };
                return Err(refuse(self, cause));
            }
        };
        // The limit is checked before each step through this one helper, which hands the handle on
        // or back.
        let open = |database: Database, step| match database.within_limit(deadline, step) {
            Ok(()) => Ok(database),
            Err(cause) => Err(refuse(database, cause)),
        };
        self = open(self, CloseStep::Entry)?;
        let exclusive = Arc::get_mut(&mut self.core).is_some();
        let alive = self.alive(!exclusive);
        if alive.shared_core
            || alive.open_reads > 0
            || alive.writer_active
            || alive.scheduler_registered
        {
            return Err(refuse(self, CloseCause::Refused(alive)));
        }
        self = open(self, CloseStep::SyncLog)?;
        if let Err(error) = self.core.owner.sync_log() {
            let step = CloseStep::SyncLog;
            return Err(refuse(self, CloseCause::Storage { step, error }));
        }
        self = open(self, CloseStep::FlushMemtables)?;
        // A stalled engine refuses a flush request or holds it back with no bound. With no writer,
        // a stall is left only by a job still outstanding, so those are waited for first.
        if let Err(cause) = self.wait_for_jobs(deadline) {
            return Err(refuse(self, cause));
        }
        if let Err(error) = self.core.owner.request_flush() {
            let step = CloseStep::FlushMemtables;
            return Err(refuse(self, CloseCause::Storage { step, error }));
        }
        self = open(self, CloseStep::WaitBackground)?;
        if let Err(cause) = self.wait_for_jobs(deadline) {
            return Err(refuse(self, cause));
        }
        self = open(self, CloseStep::DiskHeadroom)?;
        let disk_headroom = self.core.owner.store_headroom(&self.core.path);
        self = open(self, CloseStep::BeforeTeardown)?;
        drop(self);
        Ok(CloseReport {
            elapsed: started.elapsed(),
            limit,
            disk_headroom,
        })
    }

    /// The age of the oldest read pin retained by a lease or an unfinished cursor, or `None` when
    /// there is none.
    pub fn oldest_read_age(&self) -> Option<Duration> {
        self.core.txn_registry.oldest_read_age()
    }

    fn alive(&self, shared_core: bool) -> Alive {
        let reads = self.core.txn_registry.view();
        let handles = u64::try_from(Arc::strong_count(&self.core)).ok();
        Alive {
            shared_core,
            other_holders: handles
                .and_then(|handles| handles.checked_sub(1))
                .and_then(|others| others.checked_sub(reads.open_reads)),
            open_reads: reads.open_reads,
            oldest_read_age: reads.oldest_read_age,
            writer_active: self.core.txn_registry.write_active(),
            scheduler_registered: self
                .core
                .scheduler_hook
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|hook| hook.strong_count() > 0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_limit_is_usable_only_up_to_what_the_engine_can_wait() {
        let ceiling = u64::try_from(NATIVE_WAIT_CEILING_MICROS).unwrap();
        let now = Instant::now();
        // The ceiling itself is usable and one microsecond more is not, whatever the clock allows.
        assert!(within_ceiling(Duration::from_micros(ceiling)));
        assert!(!within_ceiling(Duration::from_micros(ceiling + 1)));
        // Where the clock can add the ceiling, the deadline is made; where it cannot, that is the
        // clock's own refusal and not the ceiling's.
        if now.checked_add(Duration::from_micros(ceiling)).is_some() {
            assert!(deadline(now, Duration::from_micros(ceiling)).is_ok());
        }
        assert!(deadline(now, Duration::ZERO).is_ok());
        assert!(deadline(now, CloseLimits::default().time_limit).is_ok());
        assert!(deadline(now, Duration::from_micros(ceiling + 1)).is_err());
        assert!(deadline(now, Duration::MAX).is_err());
        // The engine adds the clock to the wait in signed microseconds.
        let clock = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros();
        assert!(NATIVE_WAIT_CEILING_MICROS + clock < u128::try_from(i64::MAX).unwrap());
    }

    #[test]
    fn a_wait_is_whole_microseconds_never_zero_and_never_past_the_ceiling() {
        let ceiling = u64::try_from(NATIVE_WAIT_CEILING_MICROS).unwrap();
        assert_eq!(native_wait_micros(Duration::ZERO), None);
        assert_eq!(native_wait_micros(Duration::from_nanos(999)), None);
        assert_eq!(native_wait_micros(Duration::from_micros(1)), Some(1));
        assert_eq!(native_wait_micros(Duration::from_nanos(1_999)), Some(1));
        assert_eq!(
            native_wait_micros(Duration::from_micros(ceiling)),
            Some(ceiling)
        );
        assert_eq!(native_wait_micros(Duration::MAX), Some(ceiling));
    }
}

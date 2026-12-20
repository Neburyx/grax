//! Explicit close of a [`Database`].

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::Database;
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

impl Database {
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
    /// When nothing holds the database the handle is destroyed, which closes the engine and then
    /// releases the path, as dropping the last handle always has. The report's `elapsed` includes
    /// that destruction, which is not interrupted and not bounded by the limit. A limit that is
    /// too long to add to the clock, or above the longest the engine's waits can take, is refused
    /// as an I/O error.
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
        if Instant::now() >= deadline {
            return Err(refuse(self, CloseCause::LimitSpent(CloseStep::Entry)));
        }
        let exclusive = Arc::get_mut(&mut self.core).is_some();
        let alive = self.alive(!exclusive);
        if alive.shared_core
            || alive.open_reads > 0
            || alive.writer_active
            || alive.scheduler_registered
        {
            return Err(refuse(self, CloseCause::Refused(alive)));
        }
        if Instant::now() >= deadline {
            return Err(refuse(
                self,
                CloseCause::LimitSpent(CloseStep::BeforeTeardown),
            ));
        }
        drop(self);
        Ok(CloseReport {
            elapsed: started.elapsed(),
            limit,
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
}

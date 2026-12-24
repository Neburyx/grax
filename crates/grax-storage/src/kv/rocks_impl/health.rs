//! The engine's own signals of its condition, read from its properties.

#[cfg(any(test, feature = "fault-injection"))]
use std::sync::PoisonError;

use rocksdb::{
    properties::{ACTUAL_DELAYED_WRITE_RATE, BACKGROUND_ERRORS, IS_WRITE_STOPPED},
    DEFAULT_COLUMN_FAMILY_NAME,
};

use super::{figures::PropertySource, RocksDatabaseOwner};
use crate::{StallSignal, StorageHealth};

impl RocksDatabaseOwner {
    pub(super) fn health_from(&self, read: PropertySource<'_>) -> StorageHealth {
        let (stall, background_errors) = signals(read);
        #[cfg(any(test, feature = "fault-injection"))]
        let stall = self
            .forced_stall
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .unwrap_or(stall);
        // Read last, so a failure that the reads above reported is included.
        StorageHealth::new(stall, background_errors, self.latch.failure().cloned())
    }
}

/// The stall signal and the count of failed background jobs. The two stall figures cover the whole
/// engine, whichever family is asked; the count exists on the default family only.
fn signals(read: PropertySource<'_>) -> (StallSignal, Option<u64>) {
    let read = |property| read(DEFAULT_COLUMN_FAMILY_NAME, property);
    let figure = |property| read(property).ok().flatten();
    // The rate is zero while writes are stopped, so it is read before the stopped flag and, when
    // both are zero, again: a move between delayed and stopped during the reads is then seen.
    let delayed = figure(ACTUAL_DELAYED_WRITE_RATE);
    let stopped = figure(IS_WRITE_STOPPED);
    let delayed = match (delayed, stopped) {
        (Some(0), Some(0)) => figure(ACTUAL_DELAYED_WRITE_RATE),
        _ => delayed,
    };
    let stall = match (delayed, stopped) {
        (Some(0), Some(0)) => StallSignal::Clear,
        (Some(_), Some(_)) => StallSignal::Stalled,
        _ => StallSignal::Unknown,
    };
    (stall, figure(BACKGROUND_ERRORS))
}

#[cfg(test)]
mod tests {
    use rocksdb::properties::{
        PropName, ACTUAL_DELAYED_WRITE_RATE, BACKGROUND_ERRORS, IS_WRITE_STOPPED,
    };

    use super::{
        super::{fixtures::fresh_owner, scratch::ScratchDir},
        signals,
    };
    use crate::{StallSignal, StorageError, StorageHealthState};

    type Reading = Result<Option<u64>, StorageError>;

    fn read(stopped: Reading, delayed: Reading, errors: Reading) -> (StallSignal, Option<u64>) {
        signals(&|_, property: &'static PropName| {
            if property.as_str() == IS_WRITE_STOPPED.as_str() {
                stopped.clone()
            } else if property.as_str() == ACTUAL_DELAYED_WRITE_RATE.as_str() {
                delayed.clone()
            } else {
                assert_eq!(property.as_str(), BACKGROUND_ERRORS.as_str());
                errors.clone()
            }
        })
    }

    #[test]
    fn a_move_between_delayed_and_stopped_during_the_reads_is_not_clear() {
        let stall = |second: Reading| {
            let rates = std::cell::RefCell::new(vec![second, Ok(Some(0))]);
            signals(&|_, property: &'static PropName| {
                if property.as_str() == ACTUAL_DELAYED_WRITE_RATE.as_str() {
                    rates
                        .borrow_mut()
                        .pop()
                        .expect("the rate is read at most twice")
                } else {
                    Ok(Some(0))
                }
            })
            .0
        };
        assert_eq!(stall(Ok(Some(7))), StallSignal::Stalled);
        assert_eq!(stall(Ok(Some(0))), StallSignal::Clear);
        assert_eq!(stall(Ok(None)), StallSignal::Unknown);
    }

    #[test]
    fn a_failure_recorded_while_the_figures_are_read_is_in_that_answer() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let health = owner.health_from(&|_, _| {
            let failure = StorageError::Corrupt("x".to_owned());
            owner.latch.record(&failure);
            Err(failure)
        });
        assert_eq!(health.state, StorageHealthState::Failed);
        assert_eq!(health.stall, StallSignal::Unknown);
        assert!(matches!(health.cause, Some(StorageError::Corrupt(_))));
    }

    #[test]
    fn either_stall_figure_stalls_and_an_unread_one_leaves_the_signal_unknown() {
        let zero = || Ok(Some(0));
        let some = || Ok(Some(7));
        let unread = [|| Ok(None), || Err(StorageError::NoSpace)];
        assert_eq!(read(zero(), zero(), zero()), (StallSignal::Clear, Some(0)));
        assert_eq!(
            read(some(), zero(), some()),
            (StallSignal::Stalled, Some(7))
        );
        assert_eq!(
            read(zero(), some(), zero()),
            (StallSignal::Stalled, Some(0))
        );
        for missing in unread {
            assert_eq!(read(missing(), some(), zero()).0, StallSignal::Unknown);
            assert_eq!(read(some(), missing(), zero()).0, StallSignal::Unknown);
            assert_eq!(read(zero(), zero(), missing()), (StallSignal::Clear, None));
        }
    }
}

//! Whether an open store can take writes now, as far as the engine and the store's own record of
//! failures can say.

use crate::StorageError;

/// The store's condition, ordered so that the greater state takes precedence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum StorageHealthState {
    /// No stall was read and no failure is recorded. This promises neither that a write nor that a
    /// read will succeed.
    Healthy,
    /// The engine is delaying or stopping writes.
    Stalled,
    /// Whether the engine is stalled could not be read.
    Unknown,
    /// The store refuses writes until it is opened again. Reads are still answered.
    WriteUnavailable,
    /// Corruption was reported: the store cannot be relied on.
    Failed,
}

/// What the engine says about delaying or stopping writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StallSignal {
    /// Writes are neither delayed nor stopped.
    Clear,
    /// Writes are delayed or stopped.
    Stalled,
    /// The engine's figures could not be read.
    Unknown,
}

/// Whether the store can accept a write, as
/// [`Database::can_accept_write`](crate::Database::can_accept_write) found it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum StoreWriteCheck {
    Passed,
    /// The engine is holding writers back. Not a failure.
    Stalled,
    /// Writes would fail, for this reason.
    Refused(StorageError),
}

/// Whether the store can be read, as [`Database::can_read`](crate::Database::can_read) found it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum StoreReadCheck {
    Passed,
    Failed(StorageError),
}

/// One reading of a store's condition, as [`Database::storage_health`](crate::Database::storage_health)
/// returns it.
#[derive(Debug, Clone)]
pub struct StorageHealth {
    /// The most severe of what the engine and the store's record say.
    pub state: StorageHealthState,
    /// The engine's own write stall, whatever the state.
    pub stall: StallSignal,
    /// The engine's count of failed background jobs since this open, `None` if it could not be read.
    /// The engine does not count every failure, and the count stays after the engine recovers, so it
    /// neither proves the store healthy nor changes the state.
    pub background_errors: Option<u64>,
    /// The failure behind [`StorageHealthState::WriteUnavailable`] or
    /// [`StorageHealthState::Failed`].
    pub cause: Option<StorageError>,
}

impl StorageHealth {
    /// Combines the engine's signals with the failure the store has recorded, if any.
    pub(crate) fn new(
        stall: StallSignal,
        background_errors: Option<u64>,
        cause: Option<StorageError>,
    ) -> Self {
        let engine = match stall {
            StallSignal::Clear => StorageHealthState::Healthy,
            StallSignal::Stalled => StorageHealthState::Stalled,
            StallSignal::Unknown => StorageHealthState::Unknown,
        };
        let recorded = cause.as_ref().map(|failure| match failure {
            StorageError::Corrupt(_) => StorageHealthState::Failed,
            _ => StorageHealthState::WriteUnavailable,
        });
        Self {
            state: recorded.map_or(engine, |recorded| recorded.max(engine)),
            stall,
            background_errors,
            cause,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{StallSignal, StorageHealth, StorageHealthState as State};
    use crate::StorageError;

    #[test]
    fn the_more_severe_of_the_engine_and_the_record_is_the_state() {
        let causes = [
            (None, None),
            (Some(StorageError::NoSpace), Some(State::WriteUnavailable)),
            (
                Some(StorageError::WriteStopped),
                Some(State::WriteUnavailable),
            ),
            (
                Some(StorageError::Corrupt("x".to_owned())),
                Some(State::Failed),
            ),
        ];
        let signals = [
            (StallSignal::Clear, State::Healthy),
            (StallSignal::Stalled, State::Stalled),
            (StallSignal::Unknown, State::Unknown),
        ];
        for (cause, recorded) in causes {
            for (stall, engine) in signals {
                let health = StorageHealth::new(stall, Some(3), cause.clone());
                assert_eq!(
                    health.state,
                    recorded.unwrap_or(engine),
                    "{stall:?} {cause:?}"
                );
                assert_eq!(health.stall, stall);
                assert_eq!(health.background_errors, Some(3));
                assert_eq!(health.cause.is_some(), cause.is_some());
            }
        }
        assert!(State::Healthy < State::Stalled && State::Stalled < State::Unknown);
        assert!(State::Unknown < State::WriteUnavailable);
        assert!(State::WriteUnavailable < State::Failed);
    }
}

//! What an open store remembers of failed writes: a failure that says it can no longer write, kept
//! until a new open, and whether the engine answered a commit with an I/O error, kept until a commit
//! succeeds or a new open.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    OnceLock,
};

use crate::StorageError;

/// A value on cache lines of its own. In an `Arc` it keeps the two counts clear of every other
/// allocation's: each reader's are written for every cursor it opens, and two readers' on one
/// line would pass it between their threads each time. 128 bytes is the line of the widest
/// processor the server is built for.
#[derive(Default)]
#[repr(align(128))]
pub(crate) struct Apart<T>(pub(crate) T);

impl<T> std::ops::Deref for Apart<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

/// The latch as one reader of the store holds it, for its cursors to keep a share of. Each
/// reader's is counted apart, so that threads do not meet on the store's one count for every
/// cursor they open.
pub(crate) type ReaderLatch = std::sync::Arc<Apart<std::sync::Arc<WriteLatch>>>;

#[derive(Debug, Default)]
pub(crate) struct WriteLatch {
    /// The first report that the store cannot be relied on. It outranks `degraded`.
    unusable: OnceLock<StorageError>,
    /// The first report that further writes cannot succeed.
    degraded: OnceLock<StorageError>,
    /// Set by a commit the engine answered with an I/O status, cleared by one that succeeded.
    /// It refuses nothing.
    commit_failed_io: AtomicBool,
    /// Set by a test to make every read fail.
    #[cfg(any(test, feature = "fault-injection"))]
    forced_read_failure: AtomicBool,
}

impl WriteLatch {
    /// Keeps `error` if it says the store can no longer write. `error` must be an engine status or
    /// the commit's own outcome: a `Corrupt` from a check on stored rows may concern one record and
    /// must not be given here.
    pub(crate) fn record(&self, error: &StorageError) {
        let slot = match error {
            StorageError::Corrupt(_) => &self.unusable,
            StorageError::NoSpace
            | StorageError::BackgroundFailure(_)
            | StorageError::WriteStopped
            | StorageError::CommitSequenceExhausted => &self.degraded,
            _ => return,
        };
        // Losing to an earlier failure of the same severity is the intent.
        let _ = slot.set(error.clone());
    }

    pub(crate) fn note_commit_io_failure(&self) {
        self.commit_failed_io.store(true, Ordering::Release);
    }

    pub(crate) fn commit_succeeded(&self) {
        self.commit_failed_io.store(false, Ordering::Release);
    }

    pub(crate) fn commit_failed_io(&self) -> bool {
        self.commit_failed_io.load(Ordering::Acquire)
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) fn force_read_failures(&self, fail: bool) {
        self.forced_read_failure.store(fail, Ordering::Release);
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) fn read_failure_forced(&self) -> bool {
        self.forced_read_failure.load(Ordering::Acquire)
    }

    /// The recorded failure that refuses writes, the more severe of the two.
    pub(crate) fn failure(&self) -> Option<&StorageError> {
        self.unusable.get().or_else(|| self.degraded.get())
    }

    /// Refuses a write if a recorded failure says it cannot succeed.
    pub(crate) fn admit_write(&self) -> Result<(), StorageError> {
        match self.failure() {
            None => Ok(()),
            Some(cause) => Err(StorageError::WriteRefused {
                cause: Box::new(cause.clone()),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::WriteLatch;
    use crate::StorageError;

    fn refusal(latch: &WriteLatch) -> Option<String> {
        match latch.admit_write() {
            Ok(()) => None,
            Err(StorageError::WriteRefused { cause }) => Some(format!("{cause:?}")),
            Err(other) => panic!("not a refusal: {other:?}"),
        }
    }

    #[test]
    fn a_failure_of_one_request_records_nothing() {
        let latch = WriteLatch::default();
        for error in [
            StorageError::Io("io".to_owned()),
            StorageError::Busy {
                reason: "conflict".to_owned(),
            },
            StorageError::Codec("codec".to_owned()),
            StorageError::Cancelled,
        ] {
            latch.record(&error);
            assert_eq!(refusal(&latch), None, "{error:?}");
        }
    }

    #[test]
    fn only_a_more_severe_failure_replaces_the_recorded_one() {
        let latch = WriteLatch::default();
        latch.record(&StorageError::BackgroundFailure("flush"));
        latch.record(&StorageError::NoSpace);
        assert_eq!(
            refusal(&latch).as_deref(),
            Some(r#"BackgroundFailure("flush")"#)
        );
        latch.record(&StorageError::Corrupt("first".to_owned()));
        latch.record(&StorageError::Corrupt("second".to_owned()));
        latch.record(&StorageError::WriteStopped);
        assert_eq!(refusal(&latch).as_deref(), Some(r#"Corrupt("first")"#));
    }
}

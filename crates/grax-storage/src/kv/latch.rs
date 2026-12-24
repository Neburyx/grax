//! What an open store remembers once a failure says it can no longer write. Only a new open clears
//! it.

use std::sync::OnceLock;

use crate::StorageError;

#[derive(Debug, Default)]
pub(crate) struct WriteLatch {
    /// The first report that the store cannot be relied on. It outranks `degraded`.
    unusable: OnceLock<StorageError>,
    /// The first report that further writes cannot succeed.
    degraded: OnceLock<StorageError>,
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

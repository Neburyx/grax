//! The engine calls of a close: the sync of the write-ahead log and the bounded wait for the
//! engine's background work. Neither starts a flush, and neither cancels background work: the
//! engine's own destruction is the last step of a close.

use rocksdb::{ErrorKind, WaitForCompactOptions};

use super::{status::Site, RocksDatabaseOwner};
use crate::{
    kv::{latch::WriteLatch, owner::WaitFailure},
    StorageError,
};

impl RocksDatabaseOwner {
    /// Syncs the write-ahead log, so every acknowledged commit is on disk.
    pub(super) fn native_sync_log(&self) -> Result<(), StorageError> {
        self.inner
            .flush_wal(true)
            .map_err(|error| self.latch.engine_status(&error, Site::LogSync))
    }

    /// Waits for the outstanding flush and compaction jobs, for at most `timeout_micros`. A zero
    /// timeout would make the engine wait without end, so the caller never passes one.
    pub(super) fn native_wait_background(&self, timeout_micros: u64) -> Result<(), WaitFailure> {
        let mut options = WaitForCompactOptions::default();
        options.set_flush(false);
        options.set_abort_on_pause(true);
        options.set_timeout(timeout_micros);
        self.inner
            .wait_for_compact(&options)
            .map_err(|error| wait_failure_of_kind(&self.latch, error.kind(), error.as_ref()))
    }
}

/// What a failed wait for background work is: the engine's timed-out status is the wait running out
/// of time, and any other status is a failure classified as a compaction failure is.
pub(super) fn wait_failure_of_kind(
    latch: &WriteLatch,
    kind: ErrorKind,
    message: &str,
) -> WaitFailure {
    match kind {
        ErrorKind::TimedOut => WaitFailure::TimedOut,
        other => WaitFailure::Other(latch.classify(&other, message, Site::Compact)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::owner::DatabaseOwner;
    use crate::kv::rocks_impl::{fixtures::fresh_owner, scratch::ScratchDir};

    #[test]
    fn only_a_timed_out_status_is_a_wait_that_ran_out_of_time() {
        const SENTINEL: &str = "SECRET-engine-detail-9d2e";
        let latch = WriteLatch::default();
        assert!(matches!(
            wait_failure_of_kind(&latch, ErrorKind::TimedOut, SENTINEL),
            WaitFailure::TimedOut
        ));
        assert!(latch.admit_write().is_ok(), "a timeout records nothing");
        for kind in [
            ErrorKind::NotFound,
            ErrorKind::Corruption,
            ErrorKind::NotSupported,
            ErrorKind::InvalidArgument,
            ErrorKind::IOError,
            ErrorKind::MergeInProgress,
            ErrorKind::Incomplete,
            ErrorKind::ShutdownInProgress,
            ErrorKind::Aborted,
            ErrorKind::Busy,
            ErrorKind::Expired,
            ErrorKind::TryAgain,
            ErrorKind::CompactionTooLarge,
            ErrorKind::ColumnFamilyDropped,
            ErrorKind::Unknown,
        ] {
            let label = format!("{kind:?}");
            match wait_failure_of_kind(&latch, kind, SENTINEL) {
                WaitFailure::Other(error) => {
                    assert!(!error.to_string().contains(SENTINEL), "{label}: {error}");
                }
                WaitFailure::TimedOut => panic!("{label} is not a timeout"),
            }
        }
        assert!(matches!(
            wait_failure_of_kind(&latch, ErrorKind::Corruption, SENTINEL),
            WaitFailure::Other(StorageError::Corrupt(_))
        ));
        assert!(matches!(
            wait_failure_of_kind(
                &latch,
                ErrorKind::IOError,
                "IO error: No space left on device"
            ),
            WaitFailure::Other(StorageError::NoSpace)
        ));
    }

    #[test]
    fn a_quiet_store_syncs_its_log_and_has_no_background_work_to_wait_for() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        owner.sync_log().unwrap();
        owner.wait_background(30_000_000).unwrap_or_else(|failure| {
            panic!("a quiet store settles within the bound: {failure:?}")
        });
    }
}

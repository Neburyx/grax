//! The engine calls of a close: the sync of the write-ahead log, the request for a flush of
//! every family, and the bounded wait for the engine's background work. None cancels background
//! work: the engine's own destruction is the last step of a close.

use rocksdb::{ErrorKind, FlushOptions, WaitForCompactOptions};

use super::{status::Site, RocksDatabaseOwner};
use crate::{
    kv::{family::CfId, latch::WriteLatch, owner::WaitFailure},
    StorageError,
};

impl RocksDatabaseOwner {
    /// Syncs the write-ahead log, so every acknowledged commit is on disk.
    pub(super) fn native_sync_log(&self) -> Result<(), StorageError> {
        self.inner
            .flush_wal(true)
            .map_err(|error| self.latch.engine_status(&error, Site::LogSync))
    }

    /// Requests one atomic flush of every family and does not wait for it. A family with nothing
    /// unflushed is left alone.
    pub(super) fn native_request_flush(&self) -> Result<(), StorageError> {
        let handles = CfId::ALL
            .into_iter()
            .map(|family| self.family_handle(family))
            .collect::<Result<Vec<_>, _>>()?;
        let handles: Vec<_> = handles.iter().collect();
        let mut options = FlushOptions::default();
        options.set_wait(false);
        self.inner
            .flush_cfs_opt(&handles, &options)
            .map_err(|error| self.latch.engine_status(&error, Site::Flush))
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
/// of time, and any other status is a failure of a flush or a compaction, which the wait cannot
/// tell apart.
pub(super) fn wait_failure_of_kind(
    latch: &WriteLatch,
    kind: ErrorKind,
    message: &str,
) -> WaitFailure {
    match kind {
        ErrorKind::TimedOut => WaitFailure::TimedOut,
        other => WaitFailure::Other(latch.classify(&other, message, Site::CloseWait)),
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

#[cfg(test)]
mod destructor_tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use rocksdb::{Options, WriteBatchWithTransaction, WriteOptions};

    use super::super::{
        definitions::{default_resources, recovery_options},
        NativeDb,
    };

    /// The table files left by dropping a store that holds one logged row, with or without one
    /// empty write that skips the log before the drop.
    fn tables_after_drop(mut options: Options, unlogged: bool) -> usize {
        // A bare engine store, which the test kit's cleanup refuses to remove.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "grax-destructor-flush-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        options.create_if_missing(true);
        let db = NativeDb::open(&options, &path).unwrap();
        db.put(b"k", b"v").unwrap();
        if unlogged {
            let mut write = WriteOptions::default();
            write.disable_wal(true);
            db.write_opt(WriteBatchWithTransaction::<true>::default(), &write)
                .unwrap();
        }
        drop(db);
        let tables = std::fs::read_dir(&path)
            .unwrap()
            .filter(|entry| {
                let path = entry.as_ref().unwrap().path();
                path.extension().is_some_and(|e| e == "sst")
            })
            .count();
        std::fs::remove_dir_all(&path).unwrap();
        tables
    }

    fn options() -> Options {
        recovery_options(1 << 30, &default_resources()).unwrap()
    }

    #[test]
    fn dropping_a_store_flushes_nothing_even_after_a_write_that_skipped_the_log() {
        assert_eq!(tables_after_drop(options(), false), 0);
        assert_eq!(tables_after_drop(options(), true), 0);
        // The control: left to itself, the engine flushes on destruction after such a write.
        let engine = options()
            .get_options_from_string("avoid_flush_during_shutdown=false")
            .unwrap();
        assert_eq!(tables_after_drop(engine, true), 1);
    }
}

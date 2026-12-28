//! Selected owned-snapshot, initialization-session, and database-owner contracts (Phase R Slice 5
//! sub-slice 5f).
//!
//! An owned snapshot is a [`PointRead`](super::point::PointRead) +
//! [`SnapshotTraversal`](super::traversal::SnapshotTraversal) +
//! [`SnapshotDiagnostics`](super::traversal::SnapshotDiagnostics) producer generic over an opaque,
//! `Clone`-able **retention token** `R`, which every cursor it yields also carries a clone of -- so
//! the cursor keeps whatever ownership/registration the token represents alive for as long as it
//! lives, independent of the snapshot's own lifetime. Ordinary storage supplies `Arc<SnapshotPin>` as
//! `R`; open-time family validation supplies `()`.

use std::path::Path;
use std::time::{Duration, Instant};

use grax_core::CancellationToken;

use super::codec::LogicalValue;
use super::family::CfId;
use super::lifecycle::{DatabaseTarget, MaintenanceOutcome, MeasurementAvailability};
use super::traversal::SnapshotDiagnostics;
use super::write::SelectedWriteSession;
use crate::{
    maintenance::{FilesChangedUnknown, MaintenanceFigure},
    StorageError,
};

pub(crate) type SelectedSnapshot<R> = super::rocks_impl::RocksSnapshot<R>;
/// Ascending node reads over one snapshot through one iterator.
pub(crate) type AscendingReads = super::rocks_impl::Ascending;
/// The iterator an expansion's sources share.
pub(crate) type SharedIterator = super::rocks_impl::Share;

/// What a test can observe of the owner's snapshot leases, as plain numbers.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct LeaseObservation {
    /// Leases alive now.
    pub(crate) live_leases: u64,
    /// Leases ever opened, released or not.
    pub(crate) leases_opened: u64,
    /// The engine's own count of snapshots. A cross-check: it also counts snapshots nobody leased.
    pub(crate) engine_snapshots: u64,
}

/// One Immediate raw write transaction used only to bring a freshly created database into its
/// initial, all-families-open, fresh-metadata state, deliberately distinct from [`WriteSession`]
/// (super::write::WriteSession): ordinary `WriteSession::commit` reads-then-increments the
/// persisted `commit_seq`, which would turn a freshly written `0` into `1`, whereas fresh
/// initialization's one raw commit must leave `commit_seq == 0` untouched.
pub(crate) trait InitializationSession {
    /// Open `family`'s table once, auto-creating it.
    fn initialize_family(&self, family: CfId) -> Result<(), StorageError>;

    /// A single logical key/value write during initialization (in practice, only ever `CfId::Meta`).
    fn logical_put(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
    ) -> Result<(), StorageError>;

    /// The one raw commit for the whole initialization transaction.
    fn commit(self) -> Result<(), StorageError>;
}

pub(crate) type SelectedInitializationSession<'db> =
    super::rocks_impl::RocksInitializationSession<'db>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct BackendMeasurements {
    pub(crate) stored_bytes: MeasurementAvailability<u64>,
    pub(crate) live_bytes: MeasurementAvailability<u64>,
    pub(crate) wal_bytes: MeasurementAvailability<u64>,
    pub(crate) store_file_count: MeasurementAvailability<u64>,
}

/// The figures a maintenance run reports, each read independently: one that cannot be read is an
/// error here and does not stop the others.
pub(crate) struct MaintenanceFigures {
    pub(crate) reclaimable_estimate: MaintenanceFigure,
    pub(crate) pending_compaction: MaintenanceFigure,
    pub(crate) disk_headroom: MaintenanceFigure,
}

/// The kind of step a run did not start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RunStage {
    Flush,
    Compaction,
}

/// Where a run stopped: the pass (numbered from 1) in which the failed check happened, the family
/// and the kind of step not started, and whether the table files changed since the run began.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RunStop {
    pub(crate) pass: u32,
    pub(crate) family: CfId,
    pub(crate) stage: RunStage,
    pub(crate) files_changed: Result<bool, FilesChangedUnknown>,
}

/// How a run ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RunEnd {
    Completed(MaintenanceOutcome),
    Stopped(RunStop),
}

/// The table settings one create or open uses. Only a test build can ask for any but the designed
/// ones. It holds for that open alone: nothing records it in the store.
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TableSettingsForTest {
    /// What a product build uses.
    #[default]
    Designed,
    /// The designed settings with no codec at any level.
    Uncompressed,
    /// The engine's own codec, block size and filter settings, as earlier builds wrote tables.
    Previous,
}

/// What an owner is given to create or open a store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StoreOptions {
    /// The combined store budget: the capacity of the one shared block cache.
    pub(crate) cache_size: usize,
    /// The write-buffer manager's limit, a share of `cache_size`.
    pub(crate) write_buffer_limit: usize,
    /// The size of one family's write buffer.
    pub(crate) family_buffer: usize,
    /// The log size that makes the engine start flushing ([`crate::RecoveryConfig`]).
    pub(crate) wal_flush_trigger_bytes: u64,
    /// Whether the engine records statistics for this open. Only a test build can ask for it.
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) record_statistics: bool,
    /// Opens or creates without the engine's log tracking and without the record an open leaves,
    /// as an earlier build did. Only a test build can ask for it.
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) untracked_logs: bool,
    /// Turns the engine's automatic compaction off, so a test's recorded table files stay.
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) no_automatic_compaction: bool,
    /// Leaves out the record an open writes, with log tracking on.
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) no_open_record: bool,
    /// The table settings the families are opened with.
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) table_settings: TableSettingsForTest,
}

impl StoreOptions {
    /// The options for a validated memory configuration.
    pub(crate) fn from_memory(
        memory: &crate::MemoryConfig,
        wal_flush_trigger_bytes: u64,
    ) -> Result<Self, String> {
        let split = memory.write_buffer_split()?;
        Ok(StoreOptions {
            cache_size: memory.store_cache,
            write_buffer_limit: split.limit,
            family_buffer: split.family_buffer,
            wal_flush_trigger_bytes,
            #[cfg(any(test, feature = "fault-injection"))]
            record_statistics: false,
            #[cfg(any(test, feature = "fault-injection"))]
            untracked_logs: false,
            #[cfg(any(test, feature = "fault-injection"))]
            no_automatic_compaction: false,
            #[cfg(any(test, feature = "fault-injection"))]
            no_open_record: false,
            #[cfg(any(test, feature = "fault-injection"))]
            table_settings: TableSettingsForTest::Designed,
        })
    }
}

/// A store budget alone, with the default split and log trigger, for fixtures that open a raw
/// owner. A figure below 16 MiB, the smallest budget whose default split is permitted, stands for
/// the default budget.
#[cfg(any(test, feature = "fault-injection"))]
impl From<usize> for StoreOptions {
    fn from(cache_size: usize) -> Self {
        let memory = crate::MemoryConfig {
            store_cache: if cache_size < (16 << 20) {
                crate::MemoryConfig::DEFAULT_STORE_CACHE
            } else {
                cache_size
            },
            ..crate::MemoryConfig::default()
        };
        Self::from_memory(
            &memory,
            crate::RecoveryConfig::DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
        )
        .expect("a budget at the smallest permitted size splits")
    }
}

/// The selected database owner's create/open/acquisition surface (Phase R Slice 5 sub-slice 5f
/// Stories 6a-6b). `create_with_fault_plan_for_test`'s own neutral `FaultPlan` parameter is a
/// per-backend inherent method of the owner, not a trait method, since the wider fault-injection
/// surface it belongs to (Phase R Slice 6) is test-only, gated behind `cfg(test)`/`fault-injection`.
/// `begin_read`/`begin_write` name only already-neutral types
/// (`SelectedSnapshot<()>`/`SelectedWriteSession<'_>`), matching every other contract in this file's
/// convention of never naming a raw engine symbol directly in a trait signature.
pub(crate) trait DatabaseOwner: Sized {
    fn create(
        target: &DatabaseTarget,
        options: impl Into<StoreOptions>,
    ) -> Result<Self, StorageError>;
    #[cfg(any(test, feature = "fault-injection"))]
    fn open(
        target: &DatabaseTarget,
        options: impl Into<StoreOptions>,
    ) -> Result<Self, StorageError> {
        Self::open_observed(target, options, None)
    }
    /// [`DatabaseOwner::open`], recording into `observe` what a reopen report states. With `None`
    /// nothing is observed: no walk of the log files and no clock.
    fn open_observed(
        target: &DatabaseTarget,
        options: impl Into<StoreOptions>,
        observe: Option<&mut OpenObservation>,
    ) -> Result<Self, StorageError>;
    fn begin_read(&self) -> Result<SelectedSnapshot<()>, StorageError>;
    fn begin_write(&self) -> Result<SelectedWriteSession<'_>, StorageError>;
    /// The engine's stall and failure signals, then the recorded failure. Takes no write lane and
    /// writes nothing.
    fn storage_health(&self) -> crate::StorageHealth;
    /// The engine's work and backpressure figures, each read on its own. Takes no write lane and
    /// writes nothing.
    fn store_signals(&self) -> crate::StoreSignals;
    /// The figures of the store at `store` that cost a walk, each read on its own. Takes no write
    /// lane and writes nothing.
    fn store_file_signals(&self, store: &Path) -> crate::StoreFileSignals;
    /// Whether the latest native commit failed with an I/O status. Never calls the engine.
    fn latest_commit_failed_io(&self) -> bool;
    /// An empty write that waits for no stall and is not logged; a recorded failure answers for
    /// it. Records nothing.
    fn can_accept_write(&self) -> crate::StoreWriteCheck;
    /// The first entry of every family, read from the engine.
    fn can_read(&self) -> crate::StoreReadCheck;
    /// Refuses a write once a failure has said the store can no longer write.
    fn admit_write(&self) -> Result<(), StorageError>;
    /// Runs maintenance, checking `limit` and `cancel` before each step and before each further
    /// pass: a run whose limit has run out, or whose token is cancelled, stops there, reports
    /// where, and never claims a fixed point. With neither the run ends as a whole or fails. A
    /// completed run reports `AlreadyAtFixedPoint` on the terms of [`DatabaseOwner::maintain`]; a
    /// stopped run never does.
    fn maintain_until(
        &self,
        limit: Option<Instant>,
        cancel: Option<&CancellationToken>,
    ) -> Result<RunEnd, StorageError>;
    /// Runs maintenance with no limit and returns how it ended. `AlreadyAtFixedPoint` means the run's
    /// first pass left the table files as it found them; a run whose first pass changed them
    /// reports `WorkPerformed` even if a later pass found nothing more (at most eight passes). It
    /// is weaker than a proof that nothing was left to do, and a read of a measurement or of the commit sequence,
    /// or a snapshot opened and dropped, can leave one more round of work for the next run.
    fn maintain(&self) -> Result<MaintenanceOutcome, StorageError> {
        match self.maintain_until(None, None)? {
            RunEnd::Completed(outcome) => Ok(outcome),
            RunEnd::Stopped(_) => Err(StorageError::Io(
                "a maintenance run with no limit stopped".to_owned(),
            )),
        }
    }
    /// The figures of a maintenance report, read after a run while the lane is still held. A
    /// figure the backend has no value for is `Unavailable` as a whole, never a partial sum.
    fn maintenance_figures(&self, store: &Path) -> MaintenanceFigures;
    fn backend_measurements(
        &self,
        snapshot: &impl SnapshotDiagnostics,
        canonical_store: &Path,
    ) -> Result<BackendMeasurements, StorageError>;
    /// Writes a checkpoint of the live store into `destination`, which must not exist.
    #[cfg_attr(
        not(any(target_vendor = "apple", target_os = "linux", target_os = "android")),
        expect(dead_code, reason = "only the anchored backup calls it")
    )]
    fn checkpoint(&self, destination: &Path) -> Result<(), StorageError>;
    /// What a checkpoint that failed with this engine status text becomes, classified as a real
    /// failure is.
    #[cfg(any(test, feature = "fault-injection"))]
    #[cfg_attr(
        not(any(target_vendor = "apple", target_os = "linux", target_os = "android")),
        expect(dead_code, reason = "only the anchored backup calls it")
    )]
    fn checkpoint_status(&self, status: &str) -> StorageError;
    /// The memory the engine holds in unflushed tables, summed over every family: an estimate of
    /// what a checkpoint must write, not a bound on it.
    #[cfg_attr(
        not(any(target_vendor = "apple", target_os = "linux", target_os = "android")),
        expect(dead_code, reason = "only the anchored backup calls it")
    )]
    fn memtable_bytes(&self) -> Result<u64, StorageError>;
    /// The table files the engine holds live, with the level of each.
    #[cfg_attr(
        not(any(target_vendor = "apple", target_os = "linux", target_os = "android")),
        expect(dead_code, reason = "only the anchored backup calls it")
    )]
    fn live_table_files(&self) -> Result<Vec<TableFile>, StorageError>;
    /// Writes what an open must leave durable before the store is handed out: one synced commit
    /// that changes no row, then a flush, so that a later open can tell that the manifest still
    /// holds what this open wrote to it. It does not advance `commit_seq`. Only for a store whose
    /// identity and layout have been accepted.
    fn record_open(&self) -> Result<(), StorageError>;
    /// Syncs the write-ahead log to disk, so that every commit acknowledged so far is durable.
    fn sync_log(&self) -> Result<(), StorageError>;
    /// Asks for one flush of every family that holds unflushed rows, as one atomic flush, without
    /// waiting for it: [`wait_background`](Self::wait_background) does.
    fn request_flush(&self) -> Result<(), StorageError>;
    /// Waits for the engine's outstanding flush and compaction jobs for at most `timeout_micros`,
    /// which is never zero. It starts no flush of its own.
    fn wait_background(&self, timeout_micros: u64) -> Result<(), WaitFailure>;
    /// The bytes free to an unprivileged writer on the file system holding `store`.
    fn store_headroom(&self, store: &Path) -> MaintenanceFigure;
    /// The engine's own memory figures: the shared cache and the write-buffer manager, read from
    /// the handles the store was opened with.
    fn engine_memory(&self) -> Result<crate::EngineMemory, StorageError>;
    /// Whether a test spent a close's time limit at its check before `step`.
    #[cfg(any(test, feature = "fault-injection"))]
    fn take_close_expiry(&self, step: crate::shutdown::CloseStep) -> bool;
}

/// How a bounded wait for background work failed.
#[derive(Debug)]
pub(crate) enum WaitFailure {
    /// The wait ran out of time.
    TimedOut,
    /// The engine reported another failure.
    Other(StorageError),
}

/// What an observed open saw of itself.
#[derive(Debug)]
pub(crate) struct OpenObservation {
    /// The bytes of the write-ahead-log files, read before the native open.
    pub(crate) log_bytes: MeasurementAvailability<u64>,
    /// How long the native open attempt took, replay included: `Some` once it was made, whether it
    /// succeeded or not, and never covering the checks before it or after it.
    pub(crate) native_open: Option<Duration>,
    /// Whether the native open succeeded, so a later failure is one that follows recovery.
    pub(crate) engine_opened: bool,
}

impl OpenObservation {
    pub(crate) fn new() -> Self {
        OpenObservation {
            log_bytes: MeasurementAvailability::Unavailable,
            native_open: None,
            engine_opened: false,
        }
    }
}

/// One live table file of the engine.
#[cfg_attr(
    not(any(target_vendor = "apple", target_os = "linux", target_os = "android")),
    allow(dead_code, reason = "only the anchored backup reads it")
)]
pub(crate) struct TableFile {
    pub(crate) name: String,
    pub(crate) level: i32,
}

pub(crate) type SelectedDatabaseOwner = super::rocks_impl::RocksDatabaseOwner;

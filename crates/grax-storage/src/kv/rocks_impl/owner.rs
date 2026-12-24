//! The neutral owner contract for the RocksDB database owner.

use std::path::Path;

use std::time::Instant;

use grax_core::CancellationToken;
use rocksdb::{properties::ESTIMATE_LIVE_DATA_SIZE, WaitForCompactOptions};

use crate::{
    kv::{
        family::CfId,
        identity::{
            shaped_engine, CompatibilityMismatch, DetectedIdentity, IntendedIdentity,
            LayoutFinding, RecordedEngine,
        },
        lifecycle::{
            maintain_to_fixed_point, measure_target_wal_bytes, resolve_portable_target,
            DatabaseLifecycle, DatabaseTarget, DatabaseTargetKind, MeasurementAvailability,
        },
        owner::{
            BackendMeasurements, DatabaseOwner, MaintenanceFigures, OpenObservation, RunEnd,
            RunStage, RunStop, StoreOptions, WaitFailure,
        },
        traversal::SnapshotDiagnostics,
    },
    maintenance::{FilesChangedUnknown, MaintenanceFigure},
    tables, StorageError,
};

#[cfg(any(test, feature = "fault-injection"))]
use crate::kv::fault::MaintenanceStep;

use super::{
    bound_family,
    definitions::{
        create_reserved, default_family_finding, default_family_is_empty, family_inventory,
        listed_families, open_native, StoreResources,
    },
    status::{engine_status, Site},
    RocksDatabaseLifecycle, RocksDatabaseOwner, RocksSnapshot, RocksWriteSession,
};

/// The families whose stored bytes make up the backend's stored-byte total, the same set the
/// snapshot's stored-byte diagnostic answers for.
pub(super) const STORED_BYTES_FAMILIES: [CfId; 12] = [
    CfId::Nodes,
    CfId::Edges,
    CfId::OutAdj,
    CfId::InAdj,
    CfId::OutPair,
    CfId::LabelIndex,
    CfId::Degree,
    CfId::SelfLoopDegree,
    CfId::StatLabelCount,
    CfId::StatReltypeCount,
    CfId::PropIndex,
    CfId::StatIndexValueCount,
];

impl DatabaseOwner for RocksDatabaseOwner {
    /// Creates a store at a target that does not exist. The engine also refuses an existing store.
    /// The options size the engine's shared cache and write-buffer manager. The path must keep
    /// naming the same directory for the duration of the call: the leaf is reserved atomically, but the native create and the
    /// cleanup of a failed one act on the path by name.
    fn create(
        target: &DatabaseTarget,
        options: impl Into<StoreOptions>,
    ) -> Result<Self, StorageError> {
        RocksDatabaseLifecycle::validate_create(target)?;
        let path = target.path();
        let options = options.into();
        let resources = StoreResources::new(&options);
        let inner = create_reserved(path, options.wal_flush_trigger_bytes, &resources)?;
        Ok(Self::from_native(inner, resources))
    }

    /// Opens an existing complete store and nothing else: it does not create a store or a column
    /// family, and it does not repair one. The listed families must be exactly `default` and the
    /// Grax families, and `default` must hold no row. Every rejection that is decided before the
    /// native open leaves the directory untouched, and the directory is re-checked immediately
    /// before the native open. A rejection that follows the native open closes the handle and
    /// releases the engine's lock, and leaves every family and row as it was. The path must keep
    /// naming the same directory for the duration of the call: a directory removed inside that
    /// last window can be recreated empty by the binding, and the open then fails on its empty
    /// family list.
    ///
    /// With an observation, the log files are measured just before the native open attempt and
    /// that attempt alone is timed.
    fn open_observed(
        target: &DatabaseTarget,
        options: impl Into<StoreOptions>,
        observe: Option<&mut OpenObservation>,
    ) -> Result<Self, StorageError> {
        Self::open_with_walk(target, options, observe, measure_target_wal_bytes)
    }

    fn begin_read(&self) -> Result<RocksSnapshot<()>, StorageError> {
        Ok(RocksSnapshot::begin(self))
    }

    fn begin_write(&self) -> Result<RocksWriteSession<'_>, StorageError> {
        Ok(RocksWriteSession::begin(self))
    }

    fn admit_write(&self) -> Result<(), StorageError> {
        self.latch.admit_write()
    }

    /// Flushes and compacts every family until a pass leaves the table-file layout as it found
    /// it, in at most eight passes. A failure of a step this run started (a flush error, or a
    /// compaction failure the engine records as a background error) is returned and wins over a
    /// stop. A stop before a compaction does not ask the engine for background errors. Refused
    /// while a snapshot lease is alive, before the limit is looked at.
    ///
    /// The limit and the token are checked before each step, the first one included, and so before
    /// each pass after the first; a step is not interrupted. A run that stops reports the pass, the
    /// family and the kind of step it did not start, and whether the table files changed since it
    /// began; the step that was running is finished first.
    ///
    /// `AlreadyAtFixedPoint` here means that a flush and a manual compaction pass of every family
    /// completed with no recorded background error and no change in the live table-file list. It
    /// is weaker than a proof that nothing was left to compact: the engine can decline or abort a
    /// manual compaction without recording an error, and the pinned binding does not expose the
    /// status of a compaction call.
    fn maintain_until(
        &self,
        limit: Option<Instant>,
        cancel: Option<&CancellationToken>,
    ) -> Result<RunEnd, StorageError> {
        if self.leases.live() > 0 {
            return Err(StorageError::Busy {
                reason: "maintenance requires that no snapshot lease is alive".to_owned(),
            });
        }
        #[cfg(any(test, feature = "fault-injection"))]
        self.pause_maintenance_for_test(crate::kv::fault::MaintenancePoint::InRun);
        let mut control = RunControl::new(limit).cancelled_by(cancel);
        // A run that may not start a step, its limit spent or its token cancelled, stops before its
        // first one even when the files cannot be listed: the stop is kept, and whether the files
        // changed is then unknown. Any other run that cannot list them fails, before any step.
        let baseline = match self.table_files() {
            Ok(files) => Some(files),
            Err(_) if control.must_stop() => None,
            Err(error) => return Err(error),
        };
        let outcome = maintain_to_fixed_point(|| self.maintenance_pass(&mut control))?;
        Ok(match control.stop.take() {
            None => RunEnd::Completed(outcome),
            Some(stop) => {
                RunEnd::Stopped(stopped_at(stop, baseline.as_deref(), self.table_files()))
            }
        })
    }

    fn engine_memory(&self) -> Result<crate::EngineMemory, StorageError> {
        self.engine_memory_from(&|family, property| self.engine_property(family, property))
    }

    fn latest_commit_failed_io(&self) -> bool {
        self.latch.commit_failed_io()
    }

    fn can_accept_write(&self) -> crate::StoreWriteCheck {
        self.native_can_accept_write()
    }

    fn can_read(&self) -> crate::StoreReadCheck {
        self.native_can_read()
    }

    fn storage_health(&self) -> crate::StorageHealth {
        self.health_from(&|family, property| self.engine_property(family, property))
    }

    fn store_signals(&self) -> crate::StoreSignals {
        self.store_signals_from(&|family, property| self.signal_property(family, property))
    }

    fn store_file_signals(&self, store: &Path) -> crate::StoreFileSignals {
        self.collect_file_signals(store)
    }

    fn maintenance_figures(&self, store: &Path) -> MaintenanceFigures {
        self.collect_maintenance_figures(store)
    }

    /// The engine's own figures: the stored bytes of the twelve record, adjacency, index and
    /// counter families, an estimate of live data and the table-file count over every family, and the
    /// write-ahead-log bytes of the canonical store directory, observed last and exact for a quiet store.
    fn backend_measurements(
        &self,
        snapshot: &impl SnapshotDiagnostics,
        canonical_store: &Path,
    ) -> Result<BackendMeasurements, StorageError> {
        let mut stored_bytes = 0u64;
        for family in STORED_BYTES_FAMILIES {
            stored_bytes = stored_bytes
                .checked_add(snapshot.family_stored_bytes(family)?)
                .ok_or_else(|| {
                    StorageError::Io("backend stored-byte total overflowed".to_owned())
                })?;
        }
        let mut live_bytes = 0u64;
        for family in CfId::ALL {
            let handle = bound_family(&self.inner, family)?;
            let estimate = self
                .inner
                .property_int_value_cf(&handle, ESTIMATE_LIVE_DATA_SIZE.as_c_str())
                .map_err(|error| self.latch.engine_status(&error, Site::Measure))?
                .ok_or_else(|| {
                    StorageError::Io(format!(
                        "the engine reported no {} for column family {}",
                        ESTIMATE_LIVE_DATA_SIZE.as_str(),
                        family.descriptor().name
                    ))
                })?;
            live_bytes = live_bytes
                .checked_add(estimate)
                .ok_or_else(|| StorageError::Io("backend live-byte total overflowed".to_owned()))?;
        }
        let files = self
            .inner
            .live_files()
            .map_err(|error| self.latch.engine_status(&error, Site::Measure))?
            .len() as u64;
        let wal = measure_target_wal_bytes(&resolve_portable_target(canonical_store)?)?;
        Ok(BackendMeasurements {
            stored_bytes: MeasurementAvailability::Available(stored_bytes),
            live_bytes: MeasurementAvailability::Available(live_bytes),
            wal_bytes: MeasurementAvailability::Available(wal),
            store_file_count: MeasurementAvailability::Available(files),
        })
    }

    fn checkpoint(&self, destination: &Path) -> Result<(), StorageError> {
        self.checkpoint_to(destination)
    }

    #[cfg(any(test, feature = "fault-injection"))]
    fn checkpoint_status(&self, status: &str) -> StorageError {
        self.latch
            .classify(&rocksdb::ErrorKind::IOError, status, Site::Checkpoint)
    }

    fn memtable_bytes(&self) -> Result<u64, StorageError> {
        self.memtable_bytes_total()
    }

    fn live_table_files(&self) -> Result<Vec<crate::kv::owner::TableFile>, StorageError> {
        self.live_tables()
    }

    fn record_open(&self) -> Result<(), StorageError> {
        self.write_open_record()
    }

    fn sync_log(&self) -> Result<(), StorageError> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.close_sync_hook()?;
        self.native_sync_log()
    }

    fn request_flush(&self) -> Result<(), StorageError> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.close_flush_hook()?;
        self.native_request_flush()
    }

    fn wait_background(&self, timeout_micros: u64) -> Result<(), WaitFailure> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.close_wait_hook()?;
        self.native_wait_background(timeout_micros)
    }

    #[cfg(any(test, feature = "fault-injection"))]
    fn take_close_expiry(&self, step: crate::shutdown::CloseStep) -> bool {
        self.close_limit_spent(step)
    }

    fn store_headroom(&self, store: &Path) -> MaintenanceFigure {
        self.disk_headroom_figure(store)
    }
}

/// The one error a layout finding becomes: a migration-required rejection of a RocksDB store that
/// names this build's identity and the finding, with no schema or engine observation because the
/// metadata was not read.
fn layout_rejection(finding: LayoutFinding) -> StorageError {
    StorageError::migration_required(CompatibilityMismatch {
        intended: IntendedIdentity {
            engine: RocksDatabaseLifecycle::ENGINE,
            schema: u64::from(tables::SCHEMA_VERSION),
        },
        detected: DetectedIdentity {
            target_kind: Some(DatabaseTargetKind::Directory),
            engine: RecordedEngine::NotRead,
            schema: None,
            layout: finding,
        },
    })
}

/// A step a run did not start: the pass, the family and the kind of step.
type Stop = (u32, CfId, RunStage);

/// What a run carries from one pass to the next: its limit and token, the pass it is in, and
/// where it stopped.
pub(super) struct RunControl {
    limit: Option<Instant>,
    cancel: Option<CancellationToken>,
    pass: u32,
    stop: Option<Stop>,
}

impl RunControl {
    fn new(limit: Option<Instant>) -> Self {
        Self {
            limit,
            cancel: None,
            pass: 0,
            stop: None,
        }
    }

    /// The run also stops once `cancel`, if any, is cancelled.
    fn cancelled_by(mut self, cancel: Option<&CancellationToken>) -> Self {
        self.cancel = cancel.cloned();
        self
    }

    /// Makes the run stop at its next check: cancels its token if it has one, and otherwise makes
    /// the limit run out now.
    #[cfg(any(test, feature = "fault-injection"))]
    pub(super) fn run_out(&mut self) {
        match &self.cancel {
            Some(cancel) => cancel.cancel(),
            None => self.limit = Some(Instant::now()),
        }
    }

    /// Whether the limit has run out or the token is cancelled.
    fn must_stop(&self) -> bool {
        self.limit.is_some_and(|limit| Instant::now() >= limit)
            || self
                .cancel
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }

    /// Whether the step may start. A step that may not is recorded as where the run stopped.
    fn admit(&mut self, family: CfId, stage: RunStage) -> bool {
        let stopped = self.must_stop();
        if stopped {
            self.stop = Some((self.pass, family, stage));
        }
        !stopped
    }
}

/// Begins a pass: numbers it and checks the limit and the token for the pass's first step before
/// the table files are listed, so a run that must stop does so even when the listing would fail.
/// Returns the listing, or `None` when the run stopped.
fn start_pass<T>(
    control: &mut RunControl,
    inventory: impl FnOnce() -> Result<T, StorageError>,
) -> Result<Option<T>, StorageError> {
    control.pass += 1;
    if !control.admit(CfId::ALL[0], RunStage::Flush) {
        return Ok(None);
    }
    inventory().map(Some)
}

/// The stop, with whether the table files changed since the run began. When the files could not be
/// listed at the start or cannot be listed now, the stop is kept and the change is reported as
/// unknown.
fn stopped_at(
    (pass, family, stage): Stop,
    baseline: Option<&[(String, String, i32)]>,
    now: Result<Vec<(String, String, i32)>, StorageError>,
) -> RunStop {
    RunStop {
        pass,
        family,
        stage,
        files_changed: match (baseline, now) {
            (Some(baseline), Ok(files)) => Ok(files != baseline),
            _ => Err(FilesChangedUnknown),
        },
    }
}

impl RocksDatabaseOwner {
    /// One flush step and one compaction step of every family, in the order of the families, each
    /// started only if the run's limit and token allow it. A pass that stops returns `false`.
    /// Whether the pass changed anything is read from the engine's table-file list before and
    /// after, never assumed. A step that fails ends the pass with its error.
    fn maintenance_pass(&self, control: &mut RunControl) -> Result<bool, StorageError> {
        let Some(before) = start_pass(control, || self.table_files())? else {
            return Ok(false);
        };
        for family in CfId::ALL {
            if !self.admit_step(control, family, RunStage::Flush) {
                return Ok(false);
            }
            self.flush_step(family)?;
            #[cfg(any(test, feature = "fault-injection"))]
            self.pause_maintenance_for_test(crate::kv::fault::MaintenancePoint::BetweenSteps);
            if !self.admit_step(control, family, RunStage::Compaction) {
                return Ok(false);
            }
            self.compaction_step(family)?;
        }
        Ok(before != self.table_files()?)
    }

    /// Checks the limit and the token before a step. A test can arm the run to run out right after
    /// a step of a kind has passed this check, so the step runs and the next check stops.
    fn admit_step(&self, control: &mut RunControl, family: CfId, stage: RunStage) -> bool {
        let admitted = control.admit(family, stage);
        #[cfg(any(test, feature = "fault-injection"))]
        if admitted {
            self.expire_after_admission(control, stage);
        }
        admitted
    }

    /// The flush step: writes one family's pending data to a table file. A failure is classified
    /// as a flush failure.
    fn flush_step(&self, family: CfId) -> Result<(), StorageError> {
        let handle = bound_family(&self.inner, family)?;
        let result = self
            .inner
            .flush_cf(&handle)
            .map_err(|error| self.latch.engine_status(&error, Site::Flush));
        #[cfg(any(test, feature = "fault-injection"))]
        let result = self.step_result(MaintenanceStep::Flush, Site::Flush, result);
        result
    }

    /// The compaction step: compacts one family's whole range and waits for the compaction.
    ///
    /// The binding's compaction call returns nothing, so a compaction that fails is seen only
    /// through the engine's background error, which the wait reports; the call and the wait are
    /// one step for that reason. A failed step is an error even when it left the table-file list
    /// unchanged. A compaction the engine declines or aborts without recording an error is not
    /// seen at all.
    fn compaction_step(&self, family: CfId) -> Result<(), StorageError> {
        let handle = bound_family(&self.inner, family)?;
        self.inner
            .compact_range_cf(&handle, None::<&[u8]>, None::<&[u8]>);
        let result = self
            .inner
            .wait_for_compact(&WaitForCompactOptions::default())
            .map_err(|error| self.latch.engine_status(&error, Site::Compact));
        #[cfg(any(test, feature = "fault-injection"))]
        let result = self.step_result(MaintenanceStep::Compaction, Site::Compact, result);
        result
    }

    /// Every live table file as (family, file name, level), sorted.
    fn table_files(&self) -> Result<Vec<(String, String, i32)>, StorageError> {
        #[cfg(any(test, feature = "fault-injection"))]
        if self
            .faults
            .as_ref()
            .is_some_and(|plan| plan.take_table_listing_failure())
        {
            return Err(StorageError::Io(
                "injected table-file listing failure".to_owned(),
            ));
        }
        let mut files: Vec<_> = self
            .inner
            .live_files()
            .map_err(|error| self.latch.engine_status(&error, Site::Measure))?
            .into_iter()
            .map(|file| (file.column_family_name, file.name, file.level))
            .collect();
        files.sort();
        Ok(files)
    }
}

impl RocksDatabaseOwner {
    /// [`DatabaseOwner::open_observed`] with the walk of the log files given, so a test can make
    /// it fail.
    fn open_with_walk(
        target: &DatabaseTarget,
        options: impl Into<StoreOptions>,
        mut observe: Option<&mut OpenObservation>,
        walk: impl FnOnce(&DatabaseTarget) -> Result<u64, StorageError>,
    ) -> Result<Self, StorageError> {
        RocksDatabaseLifecycle::validate_open(target)?;
        let path = target.path();
        let listed = match listed_families(path) {
            Ok(listed) => listed,
            Err(error) => {
                // A directory this build recognises as a store and a directory it does not claim
                // are told apart only by the wording of the refusal.
                let site = Site::ManifestListing {
                    shape_recognised: shaped_engine(target) == Some(RocksDatabaseLifecycle::ENGINE),
                    path,
                };
                return Err(engine_status(&error, site));
            }
        };
        family_inventory(&listed).map_err(layout_rejection)?;
        let options = options.into();
        let resources = StoreResources::new(&options);
        if let Some(seen) = observe.as_deref_mut() {
            seen.log_bytes = walk(target).map_or(
                MeasurementAvailability::Unavailable,
                MeasurementAvailability::Available,
            );
        }
        let began = observe.is_some().then(Instant::now);
        let native = open_native(path, options.wal_flush_trigger_bytes, &resources);
        if let (Some(seen), Some(began)) = (observe, began) {
            seen.native_open = Some(began.elapsed());
            seen.engine_opened = native.is_ok();
        }
        let inner = native?;
        let empty = default_family_is_empty(&inner)
            .map_err(|error| engine_status(&error, Site::ReservedFamilies))?;
        default_family_finding(empty).map_err(layout_rejection)?;
        Ok(Self::from_native(inner, resources))
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        kv::{
            identity::rejection_support::{
                assert_rejected_create_is_inert, assert_rejected_open_is_inert,
                assert_reopens_with_id, assert_shape_migration_required, assert_target_exists,
                marker_directory, tree_bytes, REDB_HEADER,
            },
            identity::{
                CompatibilityMismatch, DetectedIdentity, EngineIdentity, IntendedIdentity,
                LayoutFinding, RecordedEngine,
            },
            lifecycle::{DatabaseTargetKind, MaintenanceOutcome, MeasurementAvailability},
            owner::DatabaseOwner,
            traversal::SnapshotDiagnostics,
        },
        tables::{self, SCHEMA_VERSION},
        Database, StorageError,
    };

    use super::super::{
        definitions::{
            column_family_name, default_resources, family_names, is_complete_family_set,
            listed_families, open_native, DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
        },
        fixtures::{
            assert_layout_rejection, expect_err, fresh_owner, raw_default_put, raw_default_rows,
            raw_delete, raw_put, raw_rows, write_all_samples, STORED_BYTES,
        },
        rejection_fixtures::rocks_fingerprint,
        scratch::{fabricate_store, tree_contents, ScratchDir},
    };
    use super::*;

    /// A stored-byte diagnostic answering every family with `answer`.
    struct Diagnostics(fn() -> Result<u64, StorageError>);

    impl SnapshotDiagnostics for Diagnostics {
        fn family_stored_bytes(&self, _family: CfId) -> Result<u64, StorageError> {
            (self.0)()
        }
    }

    #[test]
    fn a_failed_walk_is_unavailable_and_changes_neither_a_good_open_nor_a_bad_one() {
        let failing = |_: &DatabaseTarget| Err(StorageError::Io("walk".to_owned()));
        let (good, bad) = (ScratchDir::new(), ScratchDir::new());
        drop(fresh_owner(&good));
        drop(fresh_owner(&bad));
        let mut seen = OpenObservation::new();
        let target = super::super::fixtures::resolve(&good.store());
        RocksDatabaseOwner::open_with_walk(&target, 0, Some(&mut seen), failing).unwrap();
        assert_eq!(seen.log_bytes, MeasurementAvailability::Unavailable);
        assert!(seen.native_open.is_some() && seen.engine_opened);

        // A log that ends inside its last commit: the open's own error is the one returned.
        let log = std::fs::read_dir(bad.store())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|e| e == "log"))
            .expect("a log file");
        let length = std::fs::metadata(&log).unwrap().len();
        let file = std::fs::OpenOptions::new().write(true).open(&log).unwrap();
        file.set_len(length - 1).unwrap();
        let mut seen = OpenObservation::new();
        let target = super::super::fixtures::resolve(&bad.store());
        let error = RocksDatabaseOwner::open_with_walk(&target, 0, Some(&mut seen), failing)
            .err()
            .unwrap();
        assert!(matches!(error, StorageError::Corrupt(_)), "{error:?}");
        assert_eq!(seen.log_bytes, MeasurementAvailability::Unavailable);
        assert!(seen.native_open.is_some() && !seen.engine_opened);
    }

    fn all_rows(owner: &RocksDatabaseOwner) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
        CfId::ALL
            .into_iter()
            .map(|family| raw_rows(&owner.inner, family))
            .collect()
    }

    #[test]
    fn maintain_reaches_a_fixed_point_and_keeps_every_row() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let before = all_rows(&owner);

        assert_eq!(owner.maintain().unwrap(), MaintenanceOutcome::WorkPerformed);
        assert!(!owner.table_files().unwrap().is_empty());
        assert_eq!(
            owner.maintain().unwrap(),
            MaintenanceOutcome::AlreadyAtFixedPoint
        );
        assert_eq!(all_rows(&owner), before);

        drop(owner);
        let reopened =
            RocksDatabaseOwner::open(&super::super::fixtures::resolve(&dir.store()), 0).unwrap();
        assert_eq!(
            reopened.maintain().unwrap(),
            MaintenanceOutcome::AlreadyAtFixedPoint
        );
        assert_eq!(all_rows(&reopened), before);
    }

    /// Every family holds two overlapping table files, so a compaction has to write a new one.
    fn two_overlapping_table_files(owner: &RocksDatabaseOwner) {
        for _ in 0..2 {
            write_all_samples(owner);
            for family in CfId::ALL {
                let handle = bound_family(&owner.inner, family).unwrap();
                owner.inner.flush_cf(&handle).unwrap();
            }
        }
    }

    /// Makes every table file number the engine may allocate next a directory, so the engine's
    /// attempt to create that table file fails.
    fn block_the_next_table_files(store: &std::path::Path) {
        let highest = std::fs::read_dir(store)
            .unwrap()
            .filter_map(|entry| {
                let name = entry.unwrap().file_name().into_string().unwrap();
                let digits: String = name
                    .trim_start_matches("MANIFEST-")
                    .chars()
                    .take_while(char::is_ascii_digit)
                    .collect();
                digits.parse::<u64>().ok()
            })
            .max()
            .unwrap();
        for number in highest + 1..highest + 64 {
            std::fs::create_dir(store.join(format!("{number:06}.sst"))).unwrap();
        }
    }

    #[test]
    fn maintain_returns_the_error_of_a_compaction_that_fails() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        two_overlapping_table_files(&owner);
        let files_before = owner.table_files().unwrap();
        block_the_next_table_files(&dir.store());

        let error = expect_err(owner.maintain());
        assert!(
            matches!(&error, StorageError::BackgroundFailure("compaction")),
            "{error:?}"
        );
        assert_eq!(error.code(), grax_core::ErrorCode::IoError);
        assert!(owner.admit_write().is_err(), "the failure is recorded");
        assert!(
            !error.to_string().contains("sst") && !format!("{error:?}").contains("sst"),
            "{error:?}"
        );
        assert_eq!(owner.table_files().unwrap(), files_before);
    }

    #[test]
    fn maintain_returns_the_error_of_a_flush_that_fails() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let rows_before = all_rows(&owner);
        let files_before = owner.table_files().unwrap();
        assert!(files_before.is_empty());
        block_the_next_table_files(&dir.store());

        let error = expect_err(owner.maintain());
        assert!(
            matches!(&error, StorageError::BackgroundFailure("flush")),
            "{error:?}"
        );
        assert_eq!(error.code(), grax_core::ErrorCode::IoError);
        assert!(owner.admit_write().is_err(), "the failure is recorded");
        assert!(
            !error.to_string().contains("sst") && !format!("{error:?}").contains("sst"),
            "{error:?}"
        );
        assert_eq!(owner.table_files().unwrap(), files_before);
        assert_eq!(all_rows(&owner), rows_before);
    }

    type Files = Vec<(String, String, i32)>;

    /// The table files of `family` and of every other family, each sorted.
    fn split_by_family(owner: &RocksDatabaseOwner, family: CfId) -> (Files, Files) {
        owner
            .table_files()
            .unwrap()
            .into_iter()
            .partition(|(name, ..)| name == column_family_name(family))
    }

    #[test]
    fn the_flush_step_writes_one_table_file_for_its_family_only() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        assert!(owner.table_files().unwrap().is_empty());

        owner.flush_step(CfId::Nodes).unwrap();
        let (nodes, others) = split_by_family(&owner, CfId::Nodes);
        assert_eq!(nodes.len(), 1);
        assert!(others.is_empty());
    }

    #[test]
    fn the_compaction_step_rewrites_its_family_only() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        two_overlapping_table_files(&owner);
        let (nodes_before, others_before) = split_by_family(&owner, CfId::Nodes);
        assert_eq!(nodes_before.len(), 2);
        let rows_before = all_rows(&owner);

        owner.compaction_step(CfId::Nodes).unwrap();
        let (nodes_after, others_after) = split_by_family(&owner, CfId::Nodes);
        assert!(!nodes_after.is_empty());
        assert_ne!(nodes_after, nodes_before);
        assert_eq!(others_after, others_before);
        assert_eq!(all_rows(&owner), rows_before);
    }

    #[test]
    fn maintain_compacts_overlapping_table_files_when_nothing_blocks_it() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        two_overlapping_table_files(&owner);
        let files_before = owner.table_files().unwrap();

        assert_eq!(owner.maintain().unwrap(), MaintenanceOutcome::WorkPerformed);
        assert_ne!(owner.table_files().unwrap(), files_before);
    }

    #[test]
    fn maintain_is_refused_while_a_snapshot_lease_is_alive() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let snapshot = owner.begin_read().unwrap();
        assert!(matches!(owner.maintain(), Err(StorageError::Busy { .. })));
        drop(snapshot);
        assert!(owner.maintain().is_ok());
    }

    #[test]
    fn the_lease_refusal_comes_before_the_limit_is_looked_at() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let snapshot = owner.begin_read().unwrap();
        // The public path refuses earlier, so only the owner shows that a live lease beats a limit
        // that has already run out.
        let outcome = owner.maintain_until(Some(Instant::now()), None);
        assert!(
            matches!(outcome, Err(StorageError::Busy { .. })),
            "{outcome:?}"
        );
        drop(snapshot);
        assert!(matches!(
            owner.maintain_until(Some(Instant::now()), None).unwrap(),
            RunEnd::Stopped(_)
        ));
    }

    /// Runs `passes` stub passes through the same loop and control the owner uses; `run_out_in`
    /// is the pass whose last step runs the limit out.
    fn stub_run(passes_that_change: u32, run_out_in: u32) -> (MaintenanceOutcome, Option<Stop>) {
        let mut control =
            RunControl::new(Some(Instant::now() + std::time::Duration::from_secs(3600)));
        let outcome = maintain_to_fixed_point(|| {
            control.pass += 1;
            for family in CfId::ALL {
                for stage in [RunStage::Flush, RunStage::Compaction] {
                    if !control.admit(family, stage) {
                        return Ok(false);
                    }
                }
            }
            if control.pass == run_out_in {
                control.limit = Some(Instant::now());
            }
            Ok(control.pass <= passes_that_change)
        })
        .unwrap();
        (outcome, control.stop)
    }

    #[test]
    fn a_limit_that_runs_out_in_a_pass_stops_the_next_pass_at_its_first_step() {
        let (outcome, stop) = stub_run(5, 3);
        assert_eq!(outcome, MaintenanceOutcome::WorkPerformed);
        assert_eq!(stop, Some((4, CfId::Meta, RunStage::Flush)));
        // A pass that found nothing ends the run before another check, so the limit running out
        // during it stops nothing.
        let (outcome, stop) = stub_run(2, 3);
        assert_eq!((outcome, stop), (MaintenanceOutcome::WorkPerformed, None));
        // All eight passes may run; a limit that runs out in the eighth stops nothing either.
        let (outcome, stop) = stub_run(8, 8);
        assert_eq!((outcome, stop), (MaintenanceOutcome::WorkPerformed, None));
    }

    #[test]
    fn a_token_cancelled_in_the_last_step_of_a_changing_pass_stops_the_next_pass() {
        let token = CancellationToken::new();
        let mut control = RunControl::new(None).cancelled_by(Some(&token));
        maintain_to_fixed_point(|| {
            control.pass += 1;
            for family in CfId::ALL {
                for stage in [RunStage::Flush, RunStage::Compaction] {
                    if !control.admit(family, stage) {
                        return Ok(false);
                    }
                }
            }
            token.cancel();
            Ok(true)
        })
        .unwrap();
        assert_eq!(control.stop, Some((2, CfId::Meta, RunStage::Flush)));
    }

    #[test]
    fn a_pass_checks_the_limit_before_it_lists_the_table_files() {
        let failing =
            || -> Result<(), StorageError> { Err(StorageError::Io("listing".to_owned())) };
        let mut out = RunControl::new(Some(Instant::now()));
        assert!(matches!(start_pass(&mut out, failing), Ok(None)));
        assert_eq!(out.stop, Some((1, CfId::Meta, RunStage::Flush)));
        // With time left the listing is made, and its failure is the run's.
        let mut left = RunControl::new(Some(Instant::now() + std::time::Duration::from_secs(3600)));
        assert!(matches!(
            start_pass(&mut left, failing),
            Err(StorageError::Io(_))
        ));
        assert_eq!(left.stop, None);
    }

    #[test]
    fn a_stop_keeps_its_place_when_the_table_files_cannot_be_listed() {
        let stop = (2, CfId::Nodes, RunStage::Compaction);
        let file = |name: &str| ("nodes".to_owned(), name.to_owned(), 0);
        let listed = stopped_at(stop, Some(&[file("a")]), Ok(vec![file("a")]));
        assert_eq!(listed.files_changed, Ok(false));
        let changed = stopped_at(stop, Some(&[file("a")]), Ok(vec![file("b")]));
        assert_eq!(changed.files_changed, Ok(true));
        let unlisted_at_start = stopped_at(stop, None, Ok(vec![file("a")]));
        assert_eq!(unlisted_at_start.files_changed, Err(FilesChangedUnknown));
        let unknown = stopped_at(
            stop,
            Some(&[file("a")]),
            Err(StorageError::Io("listing".to_owned())),
        );
        assert_eq!(
            (
                unknown.pass,
                unknown.family,
                unknown.stage,
                unknown.files_changed
            ),
            (
                2,
                CfId::Nodes,
                RunStage::Compaction,
                Err(FilesChangedUnknown)
            )
        );
    }

    #[test]
    fn backend_measurements_are_the_engines_own_figures() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        owner.maintain().unwrap();
        let snapshot = owner.begin_read().unwrap();

        let store = dir.store();
        let measured = owner.backend_measurements(&snapshot, &store).unwrap();
        // The test's own list, so that a family left out of the total is seen.
        let expected_stored: u64 = STORED_BYTES
            .into_iter()
            .map(|family| snapshot.family_stored_bytes(family).unwrap())
            .sum();
        assert_eq!(
            measured.stored_bytes,
            MeasurementAvailability::Available(expected_stored)
        );
        assert!(expected_stored > 0);
        assert!(matches!(
            measured.live_bytes,
            MeasurementAvailability::Available(bytes) if bytes > 0
        ));
        assert_eq!(
            measured.store_file_count,
            MeasurementAvailability::Available(owner.inner.live_files().unwrap().len() as u64)
        );
        // Maintenance may leave an empty log, so zero is accepted exactly when the files sum to zero.
        let mut agreed = false;
        for _ in 0..20 {
            let before = wal_inventory(&store);
            let wal = owner
                .backend_measurements(&snapshot, &store)
                .unwrap()
                .wal_bytes;
            if let Some(files) =
                before.filter(|files| Some(files) == wal_inventory(&store).as_ref())
            {
                let sum = files.iter().map(|(_, len)| len).sum();
                assert_eq!(wal, MeasurementAvailability::Available(sum));
                agreed = true;
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(agreed, "the log file inventory never stabilised");
    }

    /// `None` when a file vanished (an unstable observation); any other failure fails the test.
    fn present<T>(result: std::io::Result<T>) -> Option<T> {
        result
            .map_err(|error| assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error}"))
            .ok()
    }

    /// The `(name, length)` of every top-level regular `<digits>.log` file, or `None` when an
    /// entry vanishes while it is listed.
    fn wal_inventory(store: &Path) -> Option<Vec<(String, u64)>> {
        let mut files = Vec::new();
        for entry in present(std::fs::read_dir(store))? {
            let entry = present(entry)?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            let digits = name.strip_suffix(".log").unwrap_or("");
            if !digits.is_empty()
                && digits.bytes().all(|byte| byte.is_ascii_digit())
                && digits.parse::<u64>().is_ok()
            {
                let metadata = present(entry.metadata())?;
                if metadata.is_file() {
                    files.push((name, metadata.len()));
                }
            }
        }
        files.sort();
        Some(files)
    }

    #[test]
    fn backend_measurements_propagate_an_observation_failure_and_an_overflow() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);

        let failing = Diagnostics(|| Err(StorageError::Io("observation failed".to_owned())));
        assert!(matches!(
            owner.backend_measurements(&failing, &dir.store()),
            Err(StorageError::Io(text)) if text == "observation failed"
        ));
        let overflowing = Diagnostics(|| Ok(u64::MAX));
        assert!(matches!(
            owner.backend_measurements(&overflowing, &dir.store()),
            Err(StorageError::Io(text)) if text == "backend stored-byte total overflowed"
        ));
    }

    #[test]
    fn database_create_then_open_round_trips_through_the_production_path() {
        let dir = ScratchDir::new();
        let path = dir.store();

        let created = Database::create(&path).unwrap();
        let id = created.database_id();
        assert_eq!(created.commit_seq().unwrap(), 0);
        drop(created);

        let mut listed = listed_families(&path).unwrap();
        listed.sort();
        let mut expected: Vec<String> = family_names().map(str::to_owned).collect();
        expected.sort();
        assert_eq!(listed, expected);
        assert!(is_complete_family_set(&listed));

        let native =
            open_native(&path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources()).unwrap();
        let meta = raw_rows(&native, CfId::Meta);
        assert_eq!(meta.len(), 14);
        assert!(meta.contains(&(
            tables::M_SCHEMA_VERSION.as_bytes().to_vec(),
            (SCHEMA_VERSION as u64).to_be_bytes().to_vec()
        )));
        assert!(meta.contains(&(
            tables::M_STORAGE_ENGINE.as_bytes().to_vec(),
            b"rocksdb".to_vec()
        )));
        for family in CfId::ALL.into_iter().filter(|family| *family != CfId::Meta) {
            assert!(raw_rows(&native, family).is_empty(), "{family:?}");
        }
        drop(native);

        let reopened = Database::open(&path).unwrap();
        assert_eq!(reopened.database_id(), id);
        assert_eq!(reopened.commit_seq().unwrap(), 0);
    }

    #[test]
    fn rocks_lifecycle_names_the_rocksdb_engine() {
        assert_eq!(RocksDatabaseLifecycle::ENGINE, EngineIdentity::RocksDb);
    }

    #[test]
    fn schema_mismatch_reports_intended_and_detected_identity_for_a_rocksdb_store() {
        let dir = ScratchDir::new();
        let path = dir.store();
        let created = Database::create(&path).unwrap();
        created.tamper_schema_version_for_test(1).unwrap();
        drop(created);

        let error = expect_err(Database::open(&path).map(drop));
        assert_eq!(error.code(), grax_core::ErrorCode::MigrationRequired);
        match error {
            StorageError::MigrationRequired {
                found,
                expected,
                compatibility,
            } => {
                assert_eq!((found, expected), (1, SCHEMA_VERSION as u64));
                assert_eq!(
                    *compatibility,
                    CompatibilityMismatch {
                        intended: IntendedIdentity {
                            engine: EngineIdentity::RocksDb,
                            schema: SCHEMA_VERSION as u64,
                        },
                        detected: DetectedIdentity {
                            target_kind: Some(DatabaseTargetKind::Directory),
                            engine: RecordedEngine::Recorded(EngineIdentity::RocksDb),
                            schema: Some(1),
                            layout: LayoutFinding::NotInspected,
                        },
                    }
                );
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    #[test]
    fn database_create_refuses_an_existing_store() {
        let dir = ScratchDir::new();
        let path = dir.store();
        let id = Database::create(&path).unwrap().database_id();

        // A pre-open refusal: the store is byte-for-byte as it was, and the path is not busy.
        assert_rejected_create_is_inert(&path, tree_bytes, |error| {
            assert_target_exists(
                error,
                EngineIdentity::RocksDb,
                DatabaseTargetKind::Directory,
                RecordedEngine::FromShape(EngineIdentity::RocksDb),
            );
        });
        assert_reopens_with_id(&path, id);
    }

    #[test]
    fn database_create_refuses_an_incomplete_store_and_changes_nothing() {
        let dir = ScratchDir::new();
        let missing_family = dir.root().join("one-family-missing");
        fabricate_store(&missing_family, Some("index_jobs"), None);
        // The shape an initialisation interrupted before its commit leaves: every family, no meta.
        let interrupted = dir.root().join("interrupted-initialization");
        fabricate_store(&interrupted, None, None);

        for path in [&missing_family, &interrupted] {
            assert_rejected_create_is_inert(path, tree_bytes, |error| {
                assert_target_exists(
                    error,
                    EngineIdentity::RocksDb,
                    DatabaseTargetKind::Directory,
                    RecordedEngine::FromShape(EngineIdentity::RocksDb),
                );
            });
        }

        // Open still rejects both, with its own findings.
        assert_layout_rejection(
            &expect_err(Database::open(&missing_family).map(drop)),
            LayoutFinding::Missing {
                count: 1,
                first: "index_jobs",
            },
        );
        match expect_err(Database::open(&interrupted).map(drop)) {
            StorageError::MigrationRequired {
                found,
                compatibility,
                ..
            } => {
                assert_eq!(found, 0);
                assert_eq!(compatibility.detected.engine, RecordedEngine::NotRecorded);
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    #[test]
    fn database_create_over_a_redb_file_is_migration_required_and_leaves_it_unchanged() {
        let dir = ScratchDir::new();
        let path = dir.store();
        std::fs::write(&path, REDB_HEADER).unwrap();

        assert_rejected_create_is_inert(&path, tree_bytes, |error| {
            assert_shape_migration_required(
                error,
                EngineIdentity::RocksDb,
                DatabaseTargetKind::File,
                EngineIdentity::Redb,
            );
        });
        assert_eq!(std::fs::read(&path).unwrap(), REDB_HEADER);
    }

    #[test]
    fn database_open_of_an_interrupted_initialization_fails_in_the_schema_read() {
        let dir = ScratchDir::new();
        let path = dir.store();
        fabricate_store(&path, None, None);
        let listed_before = listed_families(&path).unwrap();

        let error = expect_err(Database::open(&path).map(drop));
        match error {
            StorageError::MigrationRequired {
                found,
                expected,
                compatibility,
            } => {
                assert_eq!((found, expected), (0, SCHEMA_VERSION as u64));
                assert_eq!(
                    *compatibility,
                    CompatibilityMismatch {
                        intended: IntendedIdentity {
                            engine: EngineIdentity::RocksDb,
                            schema: SCHEMA_VERSION as u64,
                        },
                        detected: DetectedIdentity {
                            target_kind: Some(DatabaseTargetKind::Directory),
                            engine: RecordedEngine::NotRecorded,
                            schema: None,
                            layout: LayoutFinding::NotInspected,
                        },
                    }
                );
            }
            other => panic!("unexpected error {other:?}"),
        }

        let mut listed_after = listed_families(&path).unwrap();
        let mut listed_before = listed_before;
        listed_before.sort();
        listed_after.sort();
        assert_eq!(listed_after, listed_before);

        let native =
            open_native(&path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources()).unwrap();
        assert!(raw_rows(&native, CfId::Meta).is_empty());
    }

    #[test]
    fn engine_key_classes_are_rejected_for_a_rocksdb_store() {
        let classes: [(Option<&[u8]>, RecordedEngine); 4] = [
            (None, RecordedEngine::NotRecorded),
            (
                Some(b"redb"),
                RecordedEngine::Recorded(EngineIdentity::Redb),
            ),
            (Some(b"RocksDB"), RecordedEngine::Unrecognised),
            (Some(&[0xff]), RecordedEngine::Unrecognised),
        ];
        for (stored, recorded) in classes {
            let dir = ScratchDir::new();
            let path = dir.store();
            let created = Database::create(&path).unwrap();
            let id = created.database_id();
            drop(created);

            let native =
                open_native(&path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources()).unwrap();
            match stored {
                Some(value) => raw_put(
                    &native,
                    CfId::Meta,
                    tables::M_STORAGE_ENGINE.as_bytes(),
                    value,
                ),
                None => raw_delete(&native, CfId::Meta, tables::M_STORAGE_ENGINE.as_bytes()),
            }
            drop(native);

            assert_rejected_open_is_inert(&path, rocks_fingerprint, |error| {
                assert_eq!(error.code(), grax_core::ErrorCode::MigrationRequired);
                match error {
                    StorageError::MigrationRequired {
                        found,
                        expected,
                        compatibility,
                    } => {
                        assert_eq!((*found, *expected), (5, SCHEMA_VERSION as u64));
                        assert_eq!(
                            **compatibility,
                            CompatibilityMismatch {
                                intended: IntendedIdentity {
                                    engine: EngineIdentity::RocksDb,
                                    schema: SCHEMA_VERSION as u64,
                                },
                                detected: DetectedIdentity {
                                    target_kind: Some(DatabaseTargetKind::Directory),
                                    engine: recorded,
                                    schema: Some(SCHEMA_VERSION as u64),
                                    layout: LayoutFinding::NotInspected,
                                },
                            }
                        );
                    }
                    other => panic!("unexpected error {other:?}"),
                }
            });

            let native =
                open_native(&path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources()).unwrap();
            raw_put(
                &native,
                CfId::Meta,
                tables::M_STORAGE_ENGINE.as_bytes(),
                b"rocksdb",
            );
            drop(native);
            assert_reopens_with_id(&path, id);
        }
    }

    #[test]
    fn database_open_of_an_incomplete_family_set_fails_without_repair() {
        let dir = ScratchDir::new();
        let path = dir.store();
        fabricate_store(&path, Some("index_jobs"), None);
        let mut listed_before = listed_families(&path).unwrap();
        listed_before.sort();

        assert_rejected_open_is_inert(&path, tree_contents, |error| {
            assert_layout_rejection(
                error,
                LayoutFinding::Missing {
                    count: 1,
                    first: "index_jobs",
                },
            );
        });
        let mut listed_after = listed_families(&path).unwrap();
        listed_after.sort();
        assert_eq!(listed_after, listed_before);
    }

    #[test]
    fn database_open_of_a_store_with_an_extra_family_is_rejected_before_the_native_open() {
        let dir = ScratchDir::new();
        let path = dir.store();
        fabricate_store(&path, None, Some("extra_family"));
        let mut listed_before = listed_families(&path).unwrap();
        listed_before.sort();
        assert_eq!(listed_before.len(), 27);

        // Byte-for-byte: the native open, which writes housekeeping files, is never reached.
        assert_rejected_open_is_inert(&path, tree_contents, |error| {
            assert_layout_rejection(error, LayoutFinding::Extra { count: 1 });
        });
        let mut listed_after = listed_families(&path).unwrap();
        listed_after.sort();
        assert_eq!(listed_after, listed_before);
    }

    #[test]
    fn database_open_reports_a_missing_family_before_an_extra_one() {
        let dir = ScratchDir::new();
        let path = dir.store();
        fabricate_store(&path, Some("index_jobs"), Some("extra_family"));

        assert_rejected_open_is_inert(&path, tree_contents, |error| {
            assert_layout_rejection(
                error,
                LayoutFinding::Missing {
                    count: 1,
                    first: "index_jobs",
                },
            );
        });
    }

    #[test]
    fn database_open_of_a_store_with_a_nonempty_default_family_is_rejected_and_releases_the_lock() {
        let dir = ScratchDir::new();
        let path = dir.store();
        let created = Database::create(&path).unwrap();
        let id = created.database_id();
        drop(created);

        let native =
            open_native(&path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources()).unwrap();
        raw_default_put(&native, b"reserved-key", b"reserved-value");
        drop(native);
        let before = rocks_fingerprint(&path);
        assert_eq!(
            before.default_rows,
            vec![(b"reserved-key".to_vec(), b"reserved-value".to_vec())]
        );

        // The second attempt is not busy, so the first released the engine's lock; the families
        // and every row are as they were.
        assert_rejected_open_is_inert(&path, rocks_fingerprint, |error| {
            assert_layout_rejection(error, LayoutFinding::ReservedNotEmpty { family: "default" });
        });

        let native =
            open_native(&path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources()).unwrap();
        native.delete(b"reserved-key").unwrap();
        drop(native);
        assert_reopens_with_id(&path, id);
    }

    #[test]
    fn a_refused_default_family_or_engine_identity_leaves_no_open_record() {
        let default_row = |path: &std::path::Path| {
            let native =
                open_native(path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources()).unwrap();
            raw_default_put(&native, b"reserved-key", b"reserved-value");
        };
        let identity = |path: &std::path::Path| set_meta(path, tables::M_STORAGE_ENGINE, None);
        for damage in [&default_row as &dyn Fn(&std::path::Path), &identity] {
            let dir = ScratchDir::new();
            let path = dir.store();
            drop(Database::create(&path).unwrap());
            damage(&path);
            // The first refusal has replayed the log into tables, so a later one adds a table
            // only if it wrote a record.
            let refused = || {
                expect_err(Database::open(&path));
                tree_contents(&path)
                    .keys()
                    .filter(|name| name.extension().is_some_and(|kind| kind == "sst"))
                    .count()
            };
            let held = refused();
            assert_eq!(refused(), held);
        }
    }

    #[test]
    fn database_open_of_a_directory_with_a_marker_and_no_manifest_cannot_read_the_layout() {
        // A hand-built directory whose marker names a manifest that is not there.
        let dir = ScratchDir::new();
        marker_directory(&dir.store());
        assert_rejected_open_is_inert(&dir.store(), tree_contents, |error| {
            assert!(
                matches!(&error, StorageError::Io(text) if text == "cannot read the store layout"),
                "{error:?}"
            );
        });

        // A real store whose manifest files were removed.
        let dir = ScratchDir::new();
        let path = dir.store();
        drop(Database::create(&path).unwrap());
        let mut removed = 0;
        for entry in std::fs::read_dir(&path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_name().to_string_lossy().starts_with("MANIFEST-") {
                std::fs::remove_file(entry.path()).unwrap();
                removed += 1;
            }
        }
        assert!(removed > 0);
        assert!(path.join("CURRENT").is_file());
        assert_rejected_open_is_inert(&path, tree_contents, |error| {
            assert!(
                matches!(&error, StorageError::Io(text) if text == "cannot read the store layout"),
                "{error:?}"
            );
        });
    }

    #[test]
    fn database_open_of_an_unrecognised_directory_keeps_its_untyped_refusal() {
        let dir = ScratchDir::new();
        let empty = dir.root().join("empty-directory");
        std::fs::create_dir(&empty).unwrap();
        let engine_files = dir.root().join("engine-files-without-the-marker");
        std::fs::create_dir(&engine_files).unwrap();
        std::fs::write(engine_files.join("LOCK"), b"").unwrap();
        std::fs::write(engine_files.join("MANIFEST-000001"), b"manifest").unwrap();

        for path in [&empty, &engine_files] {
            assert_rejected_open_is_inert(path, tree_contents, |error| {
                assert!(
                    matches!(&error, StorageError::Io(text)
                        if *text == format!("not a Grax column-family store: {}", path.display())),
                    "{path:?}: {error:?}"
                );
            });
        }
    }

    #[test]
    fn family_findings_are_reported_before_the_metadata_identity_check() {
        // A missing family and an empty `meta`: the layout is reported, not the absent schema.
        let dir = ScratchDir::new();
        let path = dir.store();
        fabricate_store(&path, Some("edges"), None);
        assert_rejected_open_is_inert(&path, tree_contents, |error| {
            assert_layout_rejection(
                error,
                LayoutFinding::Missing {
                    count: 1,
                    first: "edges",
                },
            );
        });

        // Every family present, an empty `meta` and a row in `default`: `default` is reported.
        let dir = ScratchDir::new();
        let path = dir.store();
        fabricate_store(&path, None, None);
        let native =
            open_native(&path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources()).unwrap();
        raw_default_put(&native, b"reserved-key", b"reserved-value");
        drop(native);
        assert_rejected_open_is_inert(&path, rocks_fingerprint, |error| {
            assert_layout_rejection(error, LayoutFinding::ReservedNotEmpty { family: "default" });
        });
    }

    #[test]
    fn complete_store_passes_the_inventory_and_reopens_with_the_same_database_id() {
        let dir = ScratchDir::new();
        let path = dir.store();
        let created = Database::create(&path).unwrap();
        let id = created.database_id();
        drop(created);

        let first = Database::open(&path).unwrap();
        assert_eq!(first.database_id(), id);
        drop(first);
        let second = Database::open(&path).unwrap();
        assert_eq!(second.database_id(), id);
        drop(second);

        let listed = listed_families(&path).unwrap();
        assert_eq!(listed.len(), 26);
        assert!(is_complete_family_set(&listed));
        let native =
            open_native(&path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources()).unwrap();
        assert!(raw_default_rows(&native).is_empty());
    }

    /// Writes one `meta` row of the closed store at `path`, or removes it.
    fn set_meta(path: &std::path::Path, key: &str, value: Option<&[u8]>) {
        let native =
            open_native(path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources()).unwrap();
        match value {
            Some(value) => raw_put(&native, CfId::Meta, key.as_bytes(), value),
            None => raw_delete(&native, CfId::Meta, key.as_bytes()),
        }
    }

    fn assert_identity_rejection(
        error: &StorageError,
        found: u64,
        engine: RecordedEngine,
        schema: Option<u64>,
    ) {
        match error {
            StorageError::MigrationRequired {
                found: reported,
                expected,
                compatibility,
            } => {
                assert_eq!((*reported, *expected), (found, SCHEMA_VERSION as u64));
                assert_eq!(
                    **compatibility,
                    CompatibilityMismatch {
                        intended: IntendedIdentity {
                            engine: EngineIdentity::RocksDb,
                            schema: SCHEMA_VERSION as u64,
                        },
                        detected: DetectedIdentity {
                            target_kind: Some(DatabaseTargetKind::Directory),
                            engine,
                            schema,
                            layout: LayoutFinding::NotInspected,
                        },
                    }
                );
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    fn assert_own_store_exists(error: &StorageError) {
        assert_target_exists(
            error,
            EngineIdentity::RocksDb,
            DatabaseTargetKind::Directory,
            RecordedEngine::FromShape(EngineIdentity::RocksDb),
        );
    }

    fn assert_unrecognised_file_exists(error: &StorageError) {
        assert_target_exists(
            error,
            EngineIdentity::RocksDb,
            DatabaseTargetKind::File,
            RecordedEngine::NotRead,
        );
    }

    #[test]
    fn a_fresh_store_holds_exactly_the_fourteen_metadata_keys() {
        let dir = ScratchDir::new();
        drop(Database::create(dir.store()).unwrap());
        let native = open_native(
            &dir.store(),
            DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
            &default_resources(),
        )
        .unwrap();
        let meta: std::collections::BTreeMap<String, Vec<u8>> = raw_rows(&native, CfId::Meta)
            .into_iter()
            .map(|(key, value)| (String::from_utf8(key).unwrap(), value))
            .collect();

        let mut expected = [
            tables::M_SCHEMA_VERSION,
            tables::M_UUID,
            tables::M_STORAGE_ENGINE,
            tables::M_COMMIT_SEQ,
            tables::M_NEXT_NODE,
            tables::M_NEXT_EDGE,
            tables::M_NEXT_LABEL,
            tables::M_NEXT_RELTYPE,
            tables::M_NEXT_PROPKEY,
            tables::M_NEXT_INDEX,
            tables::M_NEXT_INDEX_JOB,
            tables::M_NODE_COUNT,
            tables::M_EDGE_COUNT,
            tables::M_EDGES_CREATED,
        ];
        expected.sort_unstable();
        assert_eq!(meta.keys().collect::<Vec<_>>(), expected);

        assert_eq!(tables::M_STORAGE_ENGINE, "storage_engine");
        assert_eq!(meta[tables::M_SCHEMA_VERSION], 5u64.to_be_bytes());
        assert_eq!(meta[tables::M_STORAGE_ENGINE], b"rocksdb");
        assert_eq!(meta[tables::M_COMMIT_SEQ], 0u64.to_be_bytes());
        let uuid = &meta[tables::M_UUID];
        assert_eq!(uuid.len(), 16);
        assert!(uuid.iter().any(|byte| *byte != 0));
    }

    #[test]
    fn a_missing_uuid_is_corrupt_only_after_identity_passes() {
        let dir = ScratchDir::new();
        let path = dir.store();
        drop(Database::create(&path).unwrap());

        set_meta(&path, tables::M_UUID, None);
        let error = expect_err(Database::open(&path).map(drop));
        assert!(
            matches!(&error, StorageError::Corrupt(text) if text == "missing uuid"),
            "{error:?}"
        );

        // With the identity wrong as well, the identity rejection wins.
        set_meta(&path, tables::M_STORAGE_ENGINE, Some(b"redb"));
        assert_identity_rejection(
            &expect_err(Database::open(&path).map(drop)),
            5,
            RecordedEngine::Recorded(EngineIdentity::Redb),
            Some(5),
        );
    }

    #[test]
    fn a_schema_three_store_is_rejected_inert_and_opens_once_restored() {
        let dir = ScratchDir::new();
        let path = dir.store();
        let id = Database::create(&path).unwrap().database_id();
        // The `meta` rows as version 3 laid them out.
        set_meta(&path, tables::M_SCHEMA_VERSION, Some(&3u64.to_be_bytes()));
        set_meta(&path, "stat_edges_created", None);
        set_meta(
            &path,
            "stat_max_degree_upper_bound",
            Some(&0u64.to_be_bytes()),
        );

        assert_rejected_open_is_inert(&path, rocks_fingerprint, |error| {
            assert_identity_rejection(
                error,
                3,
                RecordedEngine::Recorded(EngineIdentity::RocksDb),
                Some(3),
            );
            assert_eq!(
                error.to_string(),
                "migration required: on-disk schema 3, expected 5"
            );
        });

        set_meta(
            &path,
            tables::M_SCHEMA_VERSION,
            Some(&(SCHEMA_VERSION as u64).to_be_bytes()),
        );
        set_meta(&path, tables::M_EDGES_CREATED, Some(&0u64.to_be_bytes()));
        set_meta(&path, "stat_max_degree_upper_bound", None);
        assert_reopens_with_id(&path, id);
    }

    #[test]
    fn a_schema_two_store_is_rejected_inert_and_opens_once_restored() {
        let dir = ScratchDir::new();
        let path = dir.store();
        let id = Database::create(&path).unwrap().database_id();
        set_meta(&path, tables::M_SCHEMA_VERSION, Some(&2u64.to_be_bytes()));

        assert_rejected_open_is_inert(&path, rocks_fingerprint, |error| {
            assert_identity_rejection(
                error,
                2,
                RecordedEngine::Recorded(EngineIdentity::RocksDb),
                Some(2),
            );
        });

        set_meta(
            &path,
            tables::M_SCHEMA_VERSION,
            Some(&(SCHEMA_VERSION as u64).to_be_bytes()),
        );
        assert_reopens_with_id(&path, id);
    }

    #[test]
    fn create_refuses_a_held_or_differently_versioned_store_without_re_keying_it() {
        let dir = ScratchDir::new();
        let path = dir.store();
        let held = Database::create(&path).unwrap();
        let id = held.database_id();
        assert!(matches!(
            Database::create(&path),
            Err(StorageError::DatabaseBusy { .. })
        ));
        drop(held);
        assert_reopens_with_id(&path, id);

        Database::open(&path)
            .unwrap()
            .tamper_schema_version_for_test(1)
            .unwrap();
        assert_rejected_create_is_inert(&path, tree_bytes, assert_own_store_exists);
        assert_identity_rejection(
            &expect_err(Database::open(&path).map(drop)),
            1,
            RecordedEngine::Recorded(EngineIdentity::RocksDb),
            Some(1),
        );

        // The test, never Grax, restores the schema; the original store opens with its id.
        set_meta(
            &path,
            tables::M_SCHEMA_VERSION,
            Some(&(SCHEMA_VERSION as u64).to_be_bytes()),
        );
        assert_reopens_with_id(&path, id);
    }

    #[test]
    fn create_refuses_empty_and_unrecognised_files_and_never_initialises_them() {
        let dir = ScratchDir::new();
        let path = dir.store();
        let candidates: [&[u8]; 4] = [b"", b"not a database", &REDB_HEADER[..8], &[0xFF; 4096]];
        for contents in candidates {
            std::fs::write(&path, contents).unwrap();
            assert_rejected_create_is_inert(&path, tree_bytes, assert_unrecognised_file_exists);
            assert_eq!(std::fs::read(&path).unwrap(), contents);
        }

        // The test, never Grax, removes the file; a real store then takes its place.
        std::fs::remove_file(&path).unwrap();
        let id = Database::create(&path).unwrap().database_id();
        assert_reopens_with_id(&path, id);
    }

    #[cfg(unix)]
    #[test]
    fn create_through_a_symlink_refuses_the_target_it_names() {
        let dir = ScratchDir::new();
        let link_to = |name: &str, target: &std::path::Path| {
            let link = dir.root().join(name);
            std::os::unix::fs::symlink(target, &link).unwrap();
            link
        };
        let is_link =
            |path: &std::path::Path| std::fs::symlink_metadata(path).unwrap().is_symlink();

        let store = dir.store();
        let id = Database::create(&store).unwrap().database_id();
        let link = link_to("store-link", &store);
        assert_rejected_create_is_inert(&link, tree_bytes, assert_own_store_exists);
        assert!(is_link(&link));
        assert_reopens_with_id(&store, id);

        let shaped = dir.root().join("shaped");
        marker_directory(&shaped);
        let before = tree_bytes(&shaped);
        let link = link_to("shaped-link", &shaped);
        assert_rejected_create_is_inert(&link, tree_bytes, assert_own_store_exists);
        assert!(is_link(&link));
        assert_eq!(tree_bytes(&shaped), before);

        let foreign = dir.root().join("foreign");
        std::fs::write(&foreign, REDB_HEADER).unwrap();
        let link = link_to("foreign-link", &foreign);
        assert_rejected_create_is_inert(&link, tree_bytes, |error| {
            assert_shape_migration_required(
                error,
                EngineIdentity::RocksDb,
                DatabaseTargetKind::File,
                EngineIdentity::Redb,
            );
        });
        assert!(is_link(&link));
        assert_eq!(std::fs::read(&foreign).unwrap(), REDB_HEADER);
    }

    #[test]
    fn a_create_that_fails_while_initializing_never_leaves_a_store_that_opens() {
        let dir = ScratchDir::new();
        let path = dir.store();
        let plan = crate::FaultPlan::new();
        plan.arm_next_commit_failure();
        let error = expect_err(Database::create_with_fault_plan_for_test(&path, plan).map(drop));
        assert!(matches!(error, StorageError::Io(_)), "{error:?}");

        // The store holds its families and no metadata: it does not open, and create refuses to
        // adopt it.
        let never_opens = || {
            assert_identity_rejection(
                &expect_err(Database::open(&path).map(drop)),
                0,
                RecordedEngine::NotRecorded,
                None,
            );
        };
        never_opens();
        assert_own_store_exists(&expect_err(Database::create(&path).map(drop)));
        never_opens();

        // The way back is to destroy the leftover and create again.
        crate::destroy_database(&path).unwrap();
        let id = Database::create(&path).unwrap().database_id();
        assert_reopens_with_id(&path, id);
    }

    #[test]
    fn a_snapshot_over_a_malformed_commit_seq_is_corrupt_and_holds_no_read_slot() {
        let dir = ScratchDir::new();
        let path = dir.store();
        drop(Database::create(&path).unwrap());
        // Every commit re-derives the sequence, so only a raw write can leave it malformed.
        set_meta(&path, tables::M_COMMIT_SEQ, Some(b"bad"));

        let database = Database::open(&path).unwrap();
        assert_eq!(database.open_read_txn_count(), 0);
        let mut opened = database.lease_observation_for_test().leases_opened;
        for attempt in 0..4 {
            let error = if attempt % 2 == 0 {
                expect_err(database.snapshot_read().map(drop))
            } else {
                expect_err(database.begin_read().map(drop))
            };
            assert!(
                matches!(&error, StorageError::Corrupt(reason) if reason.contains("commit_seq")),
                "{error:?}"
            );
            assert_eq!(database.open_read_txn_count(), 0);
            let seen = database.lease_observation_for_test();
            opened += 1;
            assert_eq!(seen.leases_opened, opened, "the probe lease is opened once");
            assert_eq!(seen.live_leases, 0, "and released");
            assert_eq!(seen.engine_snapshots, 0);
        }
    }

    #[test]
    fn a_snapshot_over_a_missing_commit_seq_reads_zero_and_releases_cleanly() {
        let dir = ScratchDir::new();
        let path = dir.store();
        drop(Database::create(&path).unwrap());
        set_meta(&path, tables::M_COMMIT_SEQ, None);

        let database = Database::open(&path).unwrap();
        let snapshot = database.snapshot_read().unwrap();
        assert_eq!(snapshot.commit_seq().unwrap(), 0);
        assert_eq!(database.open_read_txn_count(), 1);
        let held = database.lease_observation_for_test();
        assert_eq!((held.live_leases, held.engine_snapshots), (1, 1));
        drop(snapshot);
        assert_eq!(database.open_read_txn_count(), 0);
        let released = database.lease_observation_for_test();
        assert_eq!((released.live_leases, released.engine_snapshots), (0, 0));
    }

    #[test]
    fn the_listed_index_ddl_rows_are_the_stored_rows_byte_for_byte() {
        let dir = ScratchDir::new();
        let path = dir.store();
        let rows = {
            let database = Database::create(&path).unwrap();
            database.create_index_named("Person", "email").unwrap();
            database.create_index_named("Person", "age").unwrap();
            database.create_index_named("Movie", "title").unwrap();
            database.index_ddl_rows_for_test().unwrap()
        };
        assert_eq!(rows.definitions.len(), 3);
        assert_eq!(rows.jobs.len(), 3);
        let definitions: Vec<_> = rows
            .definitions
            .iter()
            .map(|(key, value)| (key.to_vec(), value.to_vec()))
            .collect();
        let jobs: Vec<_> = rows
            .jobs
            .into_iter()
            .map(|(id, value)| (id.to_be_bytes().to_vec(), value))
            .collect();

        // The stored side is read from the families by name, past the neutral traversal.
        assert_eq!(
            column_family_name(CfId::IndexByDefinition),
            "index_by_definition"
        );
        assert_eq!(column_family_name(CfId::IndexJobs), "index_jobs");
        let stored =
            open_native(&path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources()).unwrap();
        assert_eq!(definitions, raw_rows(&stored, CfId::IndexByDefinition));
        assert_eq!(jobs, raw_rows(&stored, CfId::IndexJobs));
    }
}

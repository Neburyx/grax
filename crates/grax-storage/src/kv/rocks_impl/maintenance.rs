//! The figures a manual maintenance run reports, read from the engine and the file system.

use std::path::Path;

use rocksdb::properties::{
    PropName, CUR_SIZE_ALL_MEM_TABLES, ESTIMATE_LIVE_DATA_SIZE, ESTIMATE_NUM_KEYS,
    ESTIMATE_PENDING_COMPACTION_BYTES, LIVE_SST_FILES_SIZE, TOTAL_SST_FILES_SIZE,
};

#[cfg(any(test, feature = "fault-injection"))]
use crate::kv::fault::{FaultPlan, FigureProperty};

use super::{bound_family, status::Site, RocksDatabaseOwner};
use crate::{
    kv::{family::CfId, lifecycle::MeasurementAvailability, owner::MaintenanceFigures},
    maintenance::MaintenanceFigure,
    StorageError,
};

/// The engine properties that are summed over families.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Summed {
    TableFiles,
    LiveTableFiles,
    LiveData,
    PendingCompaction,
    Entries,
    Memtables,
}

impl Summed {
    fn engine(self) -> &'static PropName {
        match self {
            Self::TableFiles => TOTAL_SST_FILES_SIZE,
            Self::LiveTableFiles => LIVE_SST_FILES_SIZE,
            Self::Entries => ESTIMATE_NUM_KEYS,
            Self::Memtables => CUR_SIZE_ALL_MEM_TABLES,
            Self::LiveData => ESTIMATE_LIVE_DATA_SIZE,
            Self::PendingCompaction => ESTIMATE_PENDING_COMPACTION_BYTES,
        }
    }
}

/// The name an armed answer is filed under for the engine property a reading is about, taken from
/// that property itself, so a reading and its answer can never name different properties.
#[cfg(any(test, feature = "fault-injection"))]
fn armed_property(engine: &PropName) -> FigureProperty {
    let engine = engine.as_c_str();
    if engine == TOTAL_SST_FILES_SIZE.as_c_str() {
        FigureProperty::TableFiles
    } else if engine == ESTIMATE_LIVE_DATA_SIZE.as_c_str() {
        FigureProperty::LiveData
    } else if engine == ESTIMATE_PENDING_COMPACTION_BYTES.as_c_str() {
        FigureProperty::PendingCompaction
    } else if engine == LIVE_SST_FILES_SIZE.as_c_str() {
        FigureProperty::LiveTableBytes
    } else if engine == ESTIMATE_NUM_KEYS.as_c_str() {
        FigureProperty::EstimatedEntries
    } else if engine == CUR_SIZE_ALL_MEM_TABLES.as_c_str() {
        FigureProperty::MemtableBytes
    } else {
        panic!("a figure is summed over a property that has no armed name")
    }
}

/// Each family's reading of one property, taken when first needed and kept.
pub(super) struct FamilyReadings<R> {
    read: R,
    held: [Option<Result<Option<u64>, StorageError>>; CfId::ALL.len()],
}

impl<R: FnMut(CfId) -> Result<Option<u64>, StorageError>> FamilyReadings<R> {
    fn new(read: R) -> Self {
        Self {
            read,
            held: std::array::from_fn(|_| None),
        }
    }

    /// The readings of `families` added up. The first of them that failed gives the figure its
    /// error, and one the engine gave no value for makes the whole figure unavailable.
    pub(super) fn sum(&mut self, families: &[CfId]) -> MaintenanceFigure {
        let mut sum = 0u64;
        for &family in families {
            let read = &mut self.read;
            let value = match CfId::ALL.iter().position(|candidate| *candidate == family) {
                Some(index) => self.held[index]
                    .get_or_insert_with(|| read(family))
                    .clone()?,
                None => read(family)?,
            };
            let Some(value) = value else {
                return Ok(MeasurementAvailability::Unavailable);
            };
            sum = sum
                .checked_add(value)
                .ok_or(StorageError::CounterOverflow("maintenance figure"))?;
        }
        Ok(MeasurementAvailability::Available(sum))
    }
}

impl RocksDatabaseOwner {
    /// Every figure, each read on its own.
    pub(super) fn collect_maintenance_figures(&self, store: &Path) -> MaintenanceFigures {
        let figures = MaintenanceFigures {
            reclaimable_estimate: self
                .reclaimable_figure(self.sum_over_families(Summed::TableFiles)),
            pending_compaction: self.sum_over_families(Summed::PendingCompaction),
            disk_headroom: self.disk_headroom_figure(store),
        };
        // Counted only once all three figures are read, so a test that sees the count knows the
        // collection is over.
        #[cfg(any(test, feature = "fault-injection"))]
        self.figure_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        figures
    }

    /// The table-file bytes less the estimate of live data, each summed over every family first,
    /// then clamped at zero.
    pub(super) fn reclaimable_figure(&self, table_files: MaintenanceFigure) -> MaintenanceFigure {
        match (table_files, self.sum_over_families(Summed::LiveData)) {
            (
                Ok(MeasurementAvailability::Available(files)),
                Ok(MeasurementAvailability::Available(live)),
            ) => Ok(MeasurementAvailability::Available(
                files.saturating_sub(live),
            )),
            (Err(error), _) | (_, Err(error)) => Err(error),
            _ => Ok(MeasurementAvailability::Unavailable),
        }
    }

    /// One engine property summed over every family.
    pub(super) fn sum_over_families(&self, property: Summed) -> MaintenanceFigure {
        self.sum_over(property, &CfId::ALL)
    }

    /// One engine property summed over `families`.
    pub(super) fn sum_over(&self, property: Summed, families: &[CfId]) -> MaintenanceFigure {
        self.family_readings(property).sum(families)
    }

    /// The readings of one engine property, for figures that add up the same families.
    pub(super) fn family_readings(
        &self,
        property: Summed,
    ) -> FamilyReadings<impl FnMut(CfId) -> Result<Option<u64>, StorageError> + '_> {
        FamilyReadings::new(move |family| self.family_reading(property.engine(), family))
    }

    /// One family's reading of the engine property `engine`: the answer a test armed for that
    /// property and family, or the engine's. Both the answer and the native reading are chosen by
    /// the same two arguments.
    fn family_reading(&self, engine: &PropName, family: CfId) -> Result<Option<u64>, StorageError> {
        #[cfg(any(test, feature = "fault-injection"))]
        if let Some(answer) = self.faults.as_ref().and_then(|plan| {
            let index = CfId::ALL
                .iter()
                .position(|candidate| *candidate == family)?;
            plan.figure_answer(armed_property(engine), index)
        }) {
            return answer.reading();
        }
        let handle = bound_family(&self.inner, family)?;
        self.inner
            .property_int_value_cf(&handle, engine.as_c_str())
            .map_err(|error| self.latch.engine_status(&error, Site::Measure))
    }

    /// The disk headroom: the file system's, or the answer a test armed.
    pub(super) fn disk_headroom_figure(&self, store: &Path) -> MaintenanceFigure {
        #[cfg(any(test, feature = "fault-injection"))]
        if let Some(answer) = self.faults.as_ref().and_then(FaultPlan::headroom_answer) {
            return answer.reading().map(|bytes| {
                bytes.map_or(
                    MeasurementAvailability::Unavailable,
                    MeasurementAvailability::Available,
                )
            });
        }
        disk_headroom(store)
    }
}

/// The bytes free to an unprivileged writer on the file system holding `store`.
#[cfg(unix)]
fn disk_headroom(store: &Path) -> MaintenanceFigure {
    let fs = rustix::fs::statvfs(store).map_err(|error| StorageError::Io(error.to_string()))?;
    free_bytes(&fs)
}

/// The free bytes of the file system `fs` describes, as the figure.
#[cfg(unix)]
fn free_bytes(fs: &rustix::fs::StatVfs) -> MaintenanceFigure {
    crate::kv::lifecycle::unprivileged_free_bytes(fs)
        .map(MeasurementAvailability::Available)
        .ok_or(StorageError::CounterOverflow("maintenance figure"))
}

#[cfg(not(unix))]
fn disk_headroom(_store: &Path) -> MaintenanceFigure {
    Ok(MeasurementAvailability::Unavailable)
}

#[cfg(all(test, unix))]
mod tests {
    use rustix::fs::{StatVfs, StatVfsMountFlags};

    use super::*;
    use crate::kv::fault::FigureAnswer;
    use crate::kv::rocks_impl::{
        fixtures::{fresh_owner, write_all_samples},
        scratch::ScratchDir,
    };

    /// The engine's own reading, taken without the report's code.
    fn native(owner: &RocksDatabaseOwner, engine: &PropName, family: CfId) -> u64 {
        let handle = bound_family(&owner.inner, family).unwrap();
        owner
            .inner
            .property_int_value_cf(&handle, engine.as_c_str())
            .unwrap()
            .unwrap()
    }

    fn summed(owner: &RocksDatabaseOwner, property: Summed) -> u64 {
        match owner.sum_over_families(property) {
            Ok(MeasurementAvailability::Available(sum)) => sum,
            other => panic!("expected an available sum, got {other:?}"),
        }
    }

    #[test]
    fn sums_over_the_same_families_ask_each_family_once_and_keep_their_own_failures() {
        let asked = std::cell::RefCell::new(Vec::new());
        let outside = CfId::ALL[CfId::ALL.len() - 1];
        let mut readings = FamilyReadings::new(|family| {
            asked.borrow_mut().push(family);
            Ok((family != outside).then_some(1))
        });
        let some = &CfId::ALL[..2];
        assert!(matches!(
            readings.sum(some),
            Ok(MeasurementAvailability::Available(2))
        ));
        let all = readings.sum(&CfId::ALL);
        assert!(matches!(all, Ok(MeasurementAvailability::Unavailable)));
        // A family with no value outside a sum's own families leaves that sum whole.
        assert!(matches!(
            readings.sum(some),
            Ok(MeasurementAvailability::Available(2))
        ));
        assert!(matches!(
            readings.sum(&CfId::ALL),
            Ok(MeasurementAvailability::Unavailable)
        ));
        assert_eq!(*asked.borrow(), CfId::ALL);
    }

    #[test]
    fn one_armed_family_replaces_its_own_native_reading_only() {
        let dir = ScratchDir::new();
        let mut owner = fresh_owner(&dir);
        write_all_samples(&owner);
        for family in CfId::ALL {
            let handle = bound_family(&owner.inner, family).unwrap();
            owner.inner.flush_cf(&handle).unwrap();
        }
        let properties = [
            (
                Summed::TableFiles,
                FigureProperty::TableFiles,
                TOTAL_SST_FILES_SIZE,
            ),
            (
                Summed::PendingCompaction,
                FigureProperty::PendingCompaction,
                ESTIMATE_PENDING_COMPACTION_BYTES,
            ),
        ];
        for (property, armed, engine) in properties {
            let natives: Vec<u64> = CfId::ALL
                .into_iter()
                .map(|family| native(&owner, engine, family))
                .collect();
            let total: u64 = natives.iter().sum();
            owner.faults = Some(FaultPlan::new());
            assert_eq!(summed(&owner, property), total);
            if property == Summed::TableFiles {
                // Families differ, so replacing the wrong one changes the sum.
                assert!(natives.iter().any(|bytes| *bytes != natives[0]) && total > 0);
            }
            for (index, family_native) in natives.iter().enumerate() {
                let plan = FaultPlan::new();
                plan.arm_figure_answer(armed, index, FigureAnswer::Bytes(1_000_000_007));
                owner.faults = Some(plan);
                assert_eq!(
                    summed(&owner, property),
                    total - family_native + 1_000_000_007,
                    "family {index}"
                );
            }
        }
    }

    /// Every count distinct, so a figure built from the wrong ones cannot match.
    fn reading(bavail: u64, frsize: u64) -> StatVfs {
        StatVfs {
            f_bsize: 8192,
            f_frsize: frsize,
            f_blocks: 1_000_003,
            f_bfree: 400_009,
            f_bavail: bavail,
            f_files: 17,
            f_ffree: 13,
            f_favail: 11,
            f_fsid: 5,
            f_flag: StatVfsMountFlags::empty(),
            f_namemax: 255,
        }
    }

    #[test]
    fn free_bytes_are_the_unprivileged_blocks_times_the_fragment_size() {
        let figure = free_bytes(&reading(300_007, 512));
        assert!(matches!(
            figure,
            Ok(MeasurementAvailability::Available(153_603_584))
        ));
    }

    #[test]
    fn free_bytes_reach_the_largest_figure_and_refuse_to_pass_it() {
        let largest = free_bytes(&reading(u64::MAX, 1));
        assert!(matches!(
            largest,
            Ok(MeasurementAvailability::Available(u64::MAX))
        ));
        let over = free_bytes(&reading(u64::MAX / 2 + 1, 2));
        assert!(matches!(
            over,
            Err(StorageError::CounterOverflow("maintenance figure"))
        ));
    }
}

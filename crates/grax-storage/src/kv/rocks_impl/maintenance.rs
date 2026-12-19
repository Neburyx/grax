//! The figures a manual maintenance run reports, read from the engine and the file system.

use std::path::Path;

use rocksdb::properties::{
    PropName, ESTIMATE_LIVE_DATA_SIZE, ESTIMATE_PENDING_COMPACTION_BYTES, TOTAL_SST_FILES_SIZE,
};

use super::{
    bound_family,
    status::{engine_status, Site},
    RocksDatabaseOwner,
};
use crate::{
    kv::{family::CfId, lifecycle::MeasurementAvailability, owner::MaintenanceFigures},
    maintenance::MaintenanceFigure,
    StorageError,
};

impl RocksDatabaseOwner {
    /// Every figure, each read on its own. The reclaimable estimate is the table-file bytes minus
    /// the estimate of live data, clamped at zero.
    pub(super) fn collect_maintenance_figures(&self, store: &Path) -> MaintenanceFigures {
        let reclaimable_estimate = match (
            self.sum_over_families(TOTAL_SST_FILES_SIZE),
            self.sum_over_families(ESTIMATE_LIVE_DATA_SIZE),
        ) {
            (
                Ok(MeasurementAvailability::Available(files)),
                Ok(MeasurementAvailability::Available(live)),
            ) => Ok(MeasurementAvailability::Available(
                files.saturating_sub(live),
            )),
            (Err(error), _) | (_, Err(error)) => Err(error),
            _ => Ok(MeasurementAvailability::Unavailable),
        };
        let figures = MaintenanceFigures {
            reclaimable_estimate,
            pending_compaction: self.sum_over_families(ESTIMATE_PENDING_COMPACTION_BYTES),
            disk_headroom: disk_headroom(store),
        };
        // Counted only once all three figures are read, so a test that sees the count knows the
        // collection is over.
        #[cfg(any(test, feature = "fault-injection"))]
        self.figure_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        figures
    }

    /// One engine property summed over every family. A family the engine gives no value for makes
    /// the whole figure unavailable.
    fn sum_over_families(&self, property: &PropName) -> MaintenanceFigure {
        let mut sum = 0u64;
        for family in CfId::ALL {
            let handle = bound_family(&self.inner, family)?;
            let value = self
                .inner
                .property_int_value_cf(&handle, property.as_c_str())
                .map_err(|error| engine_status(&error, Site::Measure))?;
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

/// The bytes free to an unprivileged writer on the file system holding `store`.
#[cfg(unix)]
fn disk_headroom(store: &Path) -> MaintenanceFigure {
    let fs = rustix::fs::statvfs(store).map_err(|error| StorageError::Io(error.to_string()))?;
    free_bytes(&fs)
}

/// The blocks free to an unprivileged writer (not the blocks free to a privileged one, and not the
/// file system's size), each as large as the fragment size the counts are in.
#[cfg(unix)]
fn free_bytes(fs: &rustix::fs::StatVfs) -> MaintenanceFigure {
    fs.f_bavail
        .checked_mul(fs.f_frsize)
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

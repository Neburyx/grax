//! The engine's work and backpressure figures, read from its properties.

use std::{ffi::CStr, path::Path};

use rocksdb::{
    properties::{
        num_files_at_level, PropName, ACTUAL_DELAYED_WRITE_RATE, CFSTATS_NO_FILE_HISTOGRAM,
        IS_WRITE_STOPPED, NUM_RUNNING_COMPACTIONS, NUM_RUNNING_FLUSHES, NUM_SNAPSHOTS,
        OLDEST_SNAPSHOT_TIME,
    },
    DEFAULT_COLUMN_FAMILY_NAME,
};

#[cfg(any(test, feature = "fault-injection"))]
use crate::kv::fault::FigureProperty;

use super::{
    bound_family, figures::PropertySource, maintenance::Summed, owner::STORED_BYTES_FAMILIES,
    status::Site, RocksDatabaseOwner,
};
use crate::{
    kv::{
        family::CfId,
        lifecycle::{
            database_physical_bytes, measure_target_wal_bytes, resolve_portable_target,
            MeasurementAvailability,
        },
    },
    maintenance::MaintenanceFigure,
    Availability, Figure, StorageError, StoreFileSignals, StoreSignals,
};

/// The binding has no constant for this report.
const WRITE_STALL_STATS: &CStr = c"rocksdb.cf-write-stall-stats";

/// A count that only the text of a family's report states.
#[derive(Clone, Copy)]
enum Counted {
    Flushes,
    StallDelays,
    StallStops,
}

impl Counted {
    fn report(self) -> &'static CStr {
        match self {
            Self::Flushes => CFSTATS_NO_FILE_HISTOGRAM.as_c_str(),
            Self::StallDelays | Self::StallStops => WRITE_STALL_STATS,
        }
    }

    fn read(self, text: &str) -> Result<u64, StorageError> {
        match self {
            Self::Flushes => flush_count(text),
            Self::StallDelays => stall_count(text, "total-delays"),
            Self::StallStops => stall_count(text, "total-stops"),
        }
    }

    #[cfg(any(test, feature = "fault-injection"))]
    fn armed(self) -> FigureProperty {
        match self {
            Self::Flushes => FigureProperty::KeyspaceFlushes,
            Self::StallDelays => FigureProperty::StallDelays,
            Self::StallStops => FigureProperty::StallStops,
        }
    }
}

/// The flushes a family's compaction report counts: `Comp(cnt)` of the `High` row in its
/// by-priority table. A recognised table with no such row has seen none. This assumes the engine's
/// high-priority pool has threads: without them flushes run at `Low` and are not counted.
fn flush_count(text: &str) -> Result<u64, StorageError> {
    let bad = |what| Err(unrecognised("flush report", what));
    let mut lines = text.lines();
    let mut headers = text
        .lines()
        .filter(|line| line.split_whitespace().next() == Some("Priority"));
    let (Some(header), None) = (headers.next(), headers.next()) else {
        return bad("not one Priority header");
    };
    let columns: Vec<_> = header.split_whitespace().collect();
    let at = |name| columns.iter().position(|column| *column == name);
    // A row's size is two words under one header word, so later columns sit one further on.
    let (Some(size), Some(count)) = (at("Size"), at("Comp(cnt)")) else {
        return bad("no Size or Comp(cnt) column");
    };
    if size > count {
        return bad("the Size column follows Comp(cnt)");
    }
    lines.find(|line| *line == header);
    if !lines
        .next()
        .is_some_and(|line| !line.is_empty() && line.bytes().all(|byte| byte == b'-'))
    {
        return bad("no rule under the Priority header");
    }
    let mut high = None;
    for line in lines {
        let row: Vec<_> = line.split_whitespace().collect();
        match row.first() {
            // The table ends at an empty line.
            None => return Ok(high.unwrap_or(0)),
            Some(&("Bottom" | "Low" | "User")) => {}
            Some(&"High") if high.is_none() && row.len() == columns.len() + 1 => {
                let Ok(flushes) = row[count + 1].parse() else {
                    return bad("the flush count is not a number");
                };
                high = Some(flushes);
            }
            Some(_) => return bad("an unknown, repeated or misshapen row"),
        }
    }
    bad("the table does not end")
}

/// The value of `key` in a family's write-stall report, one line of `name: value` pairs.
fn stall_count(text: &str, key: &str) -> Result<u64, StorageError> {
    let bad = |what| Err(unrecognised("write stall report", what));
    let line = text.strip_suffix('\n').unwrap_or(text);
    if line.contains('\n') {
        return bad("more than one line");
    }
    let Some(pairs) = line.strip_prefix("Write Stall (count): ") else {
        return bad("no Write Stall heading");
    };
    let mut found = None;
    for pair in pairs.split(", ") {
        let Some((name, value)) = pair.split_once(": ") else {
            return bad("a part that is no name and value");
        };
        if name == key && found.replace(value).is_some() {
            return bad("a repeated total");
        }
    }
    let Some(Ok(count)) = found.map(str::parse) else {
        return bad("a total that is missing or not a number");
    };
    Ok(count)
}

/// The value of a per-level file count property, which the engine gives as text only.
fn level_count(property: &str, text: &str) -> Result<u64, StorageError> {
    let Ok(count) = text.parse() else {
        return Err(StorageError::Io(format!("{property} is not a count")));
    };
    Ok(count)
}

fn unrecognised(report: &str, what: &str) -> StorageError {
    StorageError::Io(format!("unrecognised {report}: {what}"))
}

impl RocksDatabaseOwner {
    /// Every figure, with the engine-wide properties read through `source`.
    pub(super) fn store_signals_from(&self, source: PropertySource<'_>) -> StoreSignals {
        // These cover the whole engine, so one family is asked.
        let one = |property: &'static PropName| {
            source(DEFAULT_COLUMN_FAMILY_NAME, property)?
                .map(Availability::Available)
                .ok_or_else(|| no_value(property.as_str()))
        };
        // The rate reads zero when a stop is the only hold, so when both read as clear it is read
        // again: a move from stopped to delayed between the reads is then not published as no stall.
        let delayed = one(ACTUAL_DELAYED_WRITE_RATE);
        let stopped = one(IS_WRITE_STOPPED);
        let delayed = match (&delayed, &stopped) {
            (Ok(Availability::Available(0)), Ok(Availability::Available(0))) => {
                one(ACTUAL_DELAYED_WRITE_RATE)
            }
            _ => delayed,
        };
        let level0 = self.files_at_level(0);
        let [keyspace_flushes] = self.report_totals([Counted::Flushes]);
        let [stall_delays, stall_stops] =
            self.report_totals([Counted::StallDelays, Counted::StallStops]);
        // Three figures add up the table-file sizes. Each family is asked once.
        let mut table_files = self.family_readings(Summed::TableFiles);
        let every_table_file = table_files.sum(&CfId::ALL);
        let stored_table_files = table_files.sum(&STORED_BYTES_FAMILIES);
        // Both figures are finished at once, the memtables read next to the table files, so that
        // little can move from a memtable to a table file in between.
        let stored_bytes = self.stored_bytes_signal(stored_table_files);
        let reclaimable_estimate_bytes = required(
            self.reclaimable_figure(every_table_file.clone()),
            "reclaimable estimate",
        );
        StoreSignals {
            pending_compaction_bytes: required(
                self.sum_over_families(Summed::PendingCompaction),
                "pending compaction estimate",
            ),
            estimated_entries: required(self.sum_over_families(Summed::Entries), "entry estimate"),
            estimated_live_bytes: required(
                self.sum_over_families(Summed::LiveData),
                "live data estimate",
            ),
            live_table_bytes: required(
                self.sum_over_families(Summed::LiveTableFiles),
                "live table size",
            ),
            total_table_bytes: required(every_table_file, "table size"),
            stored_bytes,
            reclaimable_estimate_bytes,
            running_compactions: one(NUM_RUNNING_COMPACTIONS),
            running_flushes: one(NUM_RUNNING_FLUSHES),
            keyspace_flushes,
            write_stopped: stopped.map(|figure| match figure {
                Availability::Available(value) => Availability::Available(value != 0),
                Availability::NotExposed(reason) => Availability::NotExposed(reason),
            }),
            delayed_write_rate: delayed,
            stall_delays,
            stall_stops,
            level_files: std::array::from_fn(|level| {
                let counts = match level {
                    0 => level0.clone(),
                    _ => self.files_at_level(level),
                };
                counts.and_then(|counts| {
                    counts
                        .into_iter()
                        .try_fold(0u64, u64::checked_add)
                        .map(Availability::Available)
                        .ok_or(StorageError::CounterOverflow("level file count"))
                })
            }),
            level0_files_largest_keyspace: level0
                .map(|counts| Availability::Available(counts.into_iter().max().unwrap_or(0))),
            snapshot_count: one(NUM_SNAPSHOTS),
            oldest_snapshot_unix_seconds: one(OLDEST_SNAPSHOT_TIME),
        }
    }

    /// Every figure of the store at `store` that costs a walk.
    pub(super) fn collect_file_signals(&self, store: &Path) -> StoreFileSignals {
        StoreFileSignals {
            wal_bytes: self.file_figure(
                #[cfg(any(test, feature = "fault-injection"))]
                FigureProperty::WalBytes,
                || measure_target_wal_bytes(&resolve_portable_target(store)?),
            ),
            physical_bytes: self.file_figure(
                #[cfg(any(test, feature = "fault-injection"))]
                FigureProperty::PhysicalBytes,
                || database_physical_bytes(store),
            ),
            live_table_files: self.file_figure(
                #[cfg(any(test, feature = "fault-injection"))]
                FigureProperty::LiveTableFiles,
                || {
                    let files = self
                        .inner
                        .live_files()
                        .map_err(|error| self.latch.engine_status(&error, Site::Measure))?;
                    Ok(files.len() as u64)
                },
            ),
            disk_free_bytes: free_space(self.disk_headroom_figure(store)),
        }
    }

    /// What `read` gives, or the answer a test armed for `property`.
    fn file_figure(
        &self,
        #[cfg(any(test, feature = "fault-injection"))] property: FigureProperty,
        read: impl FnOnce() -> Result<u64, StorageError>,
    ) -> Figure<u64> {
        #[cfg(any(test, feature = "fault-injection"))]
        if let Some(answer) = self
            .faults
            .as_ref()
            .and_then(|plan| plan.figure_answer(property, 0))
        {
            let value = answer.reading()?;
            return value
                .map(Availability::Available)
                .ok_or_else(|| no_value("armed figure"));
        }
        read().map(Availability::Available)
    }

    /// The engine's reading of an engine-wide property, or the answer a test armed for it.
    pub(super) fn signal_property(
        &self,
        family: &str,
        property: &'static PropName,
    ) -> Result<Option<u64>, StorageError> {
        #[cfg(any(test, feature = "fault-injection"))]
        if let Some(answer) = self
            .faults
            .as_ref()
            .and_then(|plan| plan.figure_answer(armed_signal(property)?, 0))
        {
            return answer.reading();
        }
        self.engine_property(family, property)
    }

    /// The table files and memtables of the families whose bytes are the backend's stored bytes.
    fn stored_bytes_signal(&self, table_files: MaintenanceFigure) -> Figure<u64> {
        let bytes = |figure: MaintenanceFigure| match figure? {
            MeasurementAvailability::Available(bytes) => Ok(bytes),
            MeasurementAvailability::Unavailable => Err(no_value("stored size")),
        };
        bytes(table_files)?
            .checked_add(bytes(
                self.sum_over(Summed::Memtables, &STORED_BYTES_FAMILIES),
            )?)
            .map(Availability::Available)
            .ok_or(StorageError::CounterOverflow("stored bytes"))
    }

    /// One family's engine property `name`, as text.
    fn family_text(&self, family: CfId, name: &CStr) -> Result<String, StorageError> {
        let handle = bound_family(&self.inner, family)?;
        self.inner
            .property_value_cf(&handle, name)
            .map_err(|error| self.latch.engine_status(&error, Site::Measure))?
            .ok_or_else(|| no_value(&name.to_string_lossy()))
    }

    /// Counts that share one report, from one reading of it for each family, summed over the
    /// families. Each figure fails on its own.
    fn report_totals<const N: usize>(&self, counted: [Counted; N]) -> [Figure<u64>; N] {
        let mut totals: [Result<u64, StorageError>; N] = std::array::from_fn(|_| Ok(0));
        for family in CfId::ALL {
            let text = self.family_text(family, counted[0].report());
            for (total, counted) in totals.iter_mut().zip(counted) {
                *total = total.clone().and_then(|total| {
                    #[cfg(any(test, feature = "fault-injection"))]
                    let armed = self.armed_family(counted.armed(), family);
                    #[cfg(not(any(test, feature = "fault-injection")))]
                    let armed: Option<Result<u64, StorageError>> = None;
                    let count = match armed {
                        Some(answer) => answer?,
                        None => counted.read(text.as_ref().map_err(Clone::clone)?)?,
                    };
                    total
                        .checked_add(count)
                        .ok_or(StorageError::CounterOverflow("engine report count"))
                });
            }
        }
        totals.map(|total| total.map(Availability::Available))
    }

    /// The answer a test armed for one family's `property`, if any.
    #[cfg(any(test, feature = "fault-injection"))]
    fn armed_family(
        &self,
        property: FigureProperty,
        family: CfId,
    ) -> Option<Result<u64, StorageError>> {
        let index = CfId::ALL
            .iter()
            .position(|candidate| *candidate == family)?;
        let answer = self.faults.as_ref()?.figure_answer(property, index)?;
        Some(
            answer
                .reading()
                .and_then(|value| value.ok_or_else(|| no_value("armed figure"))),
        )
    }

    /// The table files each family holds at `level`.
    fn files_at_level(&self, level: usize) -> Result<Vec<u64>, StorageError> {
        let property = num_files_at_level(level);
        CfId::ALL
            .into_iter()
            .map(|family| {
                #[cfg(any(test, feature = "fault-injection"))]
                if let Some(answer) = self.armed_family(FigureProperty::LevelFiles, family) {
                    return answer;
                }
                let text = self.family_text(family, property.as_c_str())?;
                level_count(property.as_str(), &text)
            })
            .collect()
    }
}

/// The name an armed answer for an engine-wide property is filed under.
#[cfg(any(test, feature = "fault-injection"))]
fn armed_signal(property: &PropName) -> Option<FigureProperty> {
    [
        (NUM_RUNNING_COMPACTIONS, FigureProperty::RunningCompactions),
        (NUM_RUNNING_FLUSHES, FigureProperty::RunningFlushes),
        (IS_WRITE_STOPPED, FigureProperty::WriteStopped),
        (ACTUAL_DELAYED_WRITE_RATE, FigureProperty::DelayedWriteRate),
        (NUM_SNAPSHOTS, FigureProperty::SnapshotCount),
        (OLDEST_SNAPSHOT_TIME, FigureProperty::OldestSnapshotTime),
    ]
    .into_iter()
    .find_map(|(named, armed)| (named.as_c_str() == property.as_c_str()).then_some(armed))
}

/// The free-space figure. Only a platform with no source for it gives a gap; on Unix a reading
/// with no value is an error.
fn free_space(figure: MaintenanceFigure) -> Figure<u64> {
    match figure? {
        MeasurementAvailability::Available(bytes) => Ok(Availability::Available(bytes)),
        MeasurementAvailability::Unavailable if cfg!(unix) => Err(no_value("free disk space")),
        MeasurementAvailability::Unavailable => Ok(Availability::NotExposed(
            "no free-space source on this platform",
        )),
    }
}

/// A summed figure, with a family the engine gave no value for as an error.
fn required(figure: MaintenanceFigure, what: &str) -> Figure<u64> {
    match figure? {
        MeasurementAvailability::Available(value) => Ok(Availability::Available(value)),
        MeasurementAvailability::Unavailable => Err(no_value(what)),
    }
}

fn no_value(what: &str) -> StorageError {
    StorageError::Io(format!("the engine reported no {what}"))
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use rocksdb::{BottommostLevelCompaction, CompactOptions};

    use super::*;
    use crate::kv::{
        fault::{FaultPlan, FigureAnswer},
        rocks_impl::{
            fixtures::{fresh_owner, write_all_samples},
            scratch::ScratchDir,
        },
    };

    fn value(figure: &Figure<u64>) -> u64 {
        match figure {
            Ok(Availability::Available(value)) => *value,
            other => panic!("expected a figure, got {other:?}"),
        }
    }

    /// The engine's own readings of `property` summed over `families`, taken without this code.
    fn native(owner: &RocksDatabaseOwner, property: &str, families: &[CfId]) -> u64 {
        families
            .iter()
            .map(|family| {
                let handle = bound_family(&owner.inner, *family).unwrap();
                owner
                    .inner
                    .property_int_value_cf(&handle, property)
                    .unwrap()
                    .unwrap()
            })
            .sum()
    }

    fn signals(owner: &RocksDatabaseOwner) -> StoreSignals {
        owner.store_signals_from(&|family, property| owner.engine_property(family, property))
    }

    #[test]
    fn each_size_figure_is_the_engine_property_it_names_summed_over_its_families() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        for family in CfId::ALL {
            let handle = bound_family(&owner.inner, family).unwrap();
            owner.inner.flush_cf(&handle).unwrap();
        }
        // An iterator keeps the files of its version after a compaction rewrites them.
        let nodes = bound_family(&owner.inner, CfId::Nodes).unwrap();
        let pinned = owner.inner.raw_iterator_cf(&nodes);
        let mut rewrite = CompactOptions::default();
        rewrite.set_bottommost_level_compaction(BottommostLevelCompaction::Force);
        owner
            .inner
            .compact_range_cf_opt(&nodes, None::<&[u8]>, None::<&[u8]>, &rewrite);
        // Left in the memtables.
        write_all_samples(&owner);
        owner.settle_background_work_for_test().unwrap();

        let all = &CfId::ALL[..];
        let stored = &STORED_BYTES_FAMILIES[..];
        let signals = signals(&owner);
        for (figure, property) in [
            (&signals.estimated_entries, "rocksdb.estimate-num-keys"),
            (
                &signals.estimated_live_bytes,
                "rocksdb.estimate-live-data-size",
            ),
            (&signals.live_table_bytes, "rocksdb.live-sst-files-size"),
            (&signals.total_table_bytes, "rocksdb.total-sst-files-size"),
        ] {
            assert_eq!(value(figure), native(&owner, property, all), "{property}");
        }
        let memtables = "rocksdb.cur-size-all-mem-tables";
        let files = "rocksdb.total-sst-files-size";
        assert_eq!(
            value(&signals.stored_bytes),
            native(&owner, files, stored) + native(&owner, memtables, stored)
        );
        // The store tells the plausible mistakes apart.
        assert!(value(&signals.total_table_bytes) > value(&signals.live_table_bytes));
        assert_ne!(
            native(&owner, memtables, stored),
            native(&owner, memtables, all)
        );
        drop(pinned);
    }

    #[test]
    fn stored_bytes_add_the_twelve_families_and_no_other() {
        let dir = ScratchDir::new();
        let mut owner = fresh_owner(&dir);
        let plan = FaultPlan::new();
        for (index, family) in CfId::ALL.iter().enumerate() {
            // A bit for each family of the twelve, and a large figure for each other one.
            let bytes = STORED_BYTES_FAMILIES
                .iter()
                .position(|stored| stored == family)
                .map_or(1_000_000, |bit| 1u64 << bit);
            plan.arm_figure_answer(
                FigureProperty::TableFiles,
                index,
                FigureAnswer::Bytes(bytes),
            );
            plan.arm_figure_answer(
                FigureProperty::MemtableBytes,
                index,
                FigureAnswer::Bytes(bytes << 12),
            );
        }
        owner.faults = Some(plan);
        assert_eq!(value(&signals(&owner).stored_bytes), 0xFF_FFFF);
    }

    #[test]
    fn a_property_with_no_value_is_an_error_and_the_others_are_still_read() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let signals = owner.store_signals_from(&|_, property| {
            Ok((property.as_c_str() != IS_WRITE_STOPPED.as_c_str()).then_some(3))
        });
        assert!(matches!(signals.write_stopped, Err(StorageError::Io(_))));
        assert_eq!(value(&signals.delayed_write_rate), 3);
        assert_eq!(value(&signals.running_flushes), 3);
    }

    #[test]
    fn the_rate_is_read_again_only_when_it_and_the_stop_flag_both_read_as_clear() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        for (stopped, rate_reads, rate) in [(0, 2, 17), (1, 1, 0)] {
            let reads = Cell::new(0);
            let signals = owner.store_signals_from(&|_, property| {
                if property.as_c_str() == ACTUAL_DELAYED_WRITE_RATE.as_c_str() {
                    reads.set(reads.get() + 1);
                    return Ok(Some(if reads.get() == 1 { 0 } else { 17 }));
                }
                Ok(Some(stopped))
            });
            assert_eq!(reads.get(), rate_reads, "stopped {stopped}");
            assert_eq!(value(&signals.delayed_write_rate), rate);
        }
    }

    /// The `meta` family's report after one flush, as the pinned engine wrote it, cut after the
    /// line that follows the by-priority table.
    const FLUSH_REPORT: &str = "
** Compaction Stats [meta] **
Level    Files   Size     Score Read(GB)  Rn(GB) Rnp1(GB) Write(GB) WPreComp(GB) Wnew(GB) Moved(GB) W-Amp Rd(MB/s) Wr(MB/s) Comp(sec) CompMergeCPU(sec) Comp(cnt) Avg(sec) KeyIn KeyDrop Rblob(GB) Wblob(GB)
-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
  L0      1/0      1.46 KB   0.2      0.0     0.0      0.0       0.0       0.0      0.0       0.0   1.0      0.0      1.8      0.00              0.00         1    0.001       3      0       0.0       0.0
 Sum      1/0      1.46 KB   0.0      0.0     0.0      0.0       0.0       0.0      0.0       0.0   1.0      0.0      1.8      0.00              0.00         1    0.001       3      0       0.0       0.0
 Int      0/0      0.00 KB   0.0      0.0     0.0      0.0       0.0       0.0      0.0       0.0   1.0      0.0      1.8      0.00              0.00         1    0.001       3      0       0.0       0.0

** Compaction Stats [meta] **
Priority    Files   Size     Score Read(GB)  Rn(GB) Rnp1(GB) Write(GB) WPreComp(GB) Wnew(GB) Moved(GB) W-Amp Rd(MB/s) Wr(MB/s) Comp(sec) CompMergeCPU(sec) Comp(cnt) Avg(sec) KeyIn KeyDrop Rblob(GB) Wblob(GB)
----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
High      0/0      0.00 KB   0.0      0.0     0.0      0.0       0.0       0.0      0.0       0.0   0.0      0.0      1.8      0.00              0.00         1    0.001       3      0       0.0       0.0

Blob file count: 0, total size: 0.0 GB, garbage size: 0.0 GB, space amp: 0.0
";

    /// A write-stall report as the pinned engine wrote it with every count zero. The delays and
    /// stops of the level-0, memtable and pending-compaction causes, and the two totals, are edited
    /// so that each total differs from every single cause.
    const STALL_REPORT: &str = "Write Stall (count): cf-l0-file-count-limit-delays-with-ongoing-compaction: 0, cf-l0-file-count-limit-stops-with-ongoing-compaction: 0, l0-file-count-limit-delays: 12, l0-file-count-limit-stops: 1, memtable-limit-delays: 3, memtable-limit-stops: 2, pending-compaction-bytes-delays: 4, pending-compaction-bytes-stops: 5, total-delays: 19, total-stops: 8\n";

    fn high_row() -> &'static str {
        FLUSH_REPORT
            .lines()
            .find(|line| line.starts_with("High"))
            .unwrap()
    }

    #[test]
    fn a_level_count_is_a_number_or_an_error() {
        assert_eq!(level_count("files", "7").unwrap(), 7);
        for text in ["", "many", "-1", "7 files"] {
            assert!(level_count("files", text).is_err(), "{text:?}");
        }
    }

    #[test]
    fn a_recognised_flush_report_gives_its_high_row_and_zero_without_one() {
        assert_eq!(flush_count(FLUSH_REPORT).unwrap(), 1);
        let none = FLUSH_REPORT.replace(&format!("{}\n", high_row()), "");
        assert_eq!(flush_count(&none).unwrap(), 0);
    }

    #[test]
    fn an_unrecognised_flush_report_is_an_error() {
        let row = high_row();
        let header = FLUSH_REPORT
            .lines()
            .find(|line| line.starts_with("Priority"))
            .unwrap();
        let rule = FLUSH_REPORT
            .lines()
            .rfind(|line| line.starts_with('-'))
            .unwrap();
        let rule_over_high = format!("\n{rule}\nHigh");
        let cases = [
            ("Priority ", "Prio ".to_owned()),
            (header, format!("{header}\n{header}")),
            (header, header.replace("Comp(cnt)", "Count")),
            (header, header.replace("Size", "Bytes")),
            (row, format!("{row}\n{row}")),
            (row, row.replace("High", "Urgent")),
            (row, row.replace("0.00 KB", "0.00KB")),
            (row, row.replace("  1    0.001", "  x    0.001")),
            ("\n\nBlob", "\nBlob".to_owned()),
            (rule_over_high.as_str(), "\nHigh".to_owned()),
        ];
        for (from, to) in cases {
            let text = FLUSH_REPORT.replacen(from, &to, 1);
            assert_ne!(text, FLUSH_REPORT, "{from}");
            assert!(flush_count(&text).is_err(), "{to}");
        }
        let cut = &FLUSH_REPORT[..FLUSH_REPORT.find(row).unwrap()];
        assert!(flush_count(cut).is_err());
        assert!(flush_count("").is_err());
    }

    #[test]
    fn a_stall_report_gives_each_total_and_anything_else_is_an_error() {
        assert_eq!(Counted::StallDelays.read(STALL_REPORT).unwrap(), 19);
        assert_eq!(Counted::StallStops.read(STALL_REPORT).unwrap(), 8);
        for (from, to) in [
            ("total-delays: 19", "delays-in-all: 19"),
            ("total-delays: 19", "total-delays: many"),
            ("total-delays: 19", "total-delays: 19, total-delays: 19"),
            ("total-delays: 19", "total-delays 19"),
            ("Write Stall", "Stall"),
            (
                "total-stops: 8\n",
                "total-stops: 8\ninterval: 3 total count\n",
            ),
        ] {
            let text = STALL_REPORT.replacen(from, to, 1);
            assert!(stall_count(&text, "total-delays").is_err(), "{to}");
        }
        assert!(stall_count("", "total-stops").is_err());
    }
}

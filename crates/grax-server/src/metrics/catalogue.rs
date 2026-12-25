//! Every sampled metric: its name, unit, type, help and closed set of series.
//!
//! A help text says what a figure leaves out, so that an estimate or a count with a gap is never
//! read as exact.

/// The label value naming the engine. It is the one place the engine is named.
pub(super) const ENGINE: &str = "rocksdb";

/// The metrics that are not published: the engine or the platform has no figure for them, or, for
/// resident memory, nothing reads it here yet.
pub(super) const UNIMPLEMENTED: &[&str] = &[
    "compaction_work_memory",
    "read_reservation_bytes",
    "pinned_bytes_outside_shared_cache",
    "native_memory_beyond_table_readers",
    "exact_engine_memory_peak",
    "replayed_log_volume",
    "recovery_flush_count",
    "process_resident_memory",
];

/// The figures that are sampled together and share an age.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Group {
    /// What the engine reports about itself.
    Engine,
    /// What a walk of the store directory finds.
    Files,
}

impl Group {
    pub(super) const ALL: [Self; 2] = [Self::Engine, Self::Files];

    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Engine => "engine",
            Self::Files => "files",
        }
    }
}

/// What one series is read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Signal {
    PendingCompactionBytes,
    EstimatedEntries,
    EstimatedLiveBytes,
    LiveTableBytes,
    HeldTableBytes,
    StoredBytes,
    ReclaimableBytes,
    RunningCompactions,
    RunningFlushes,
    KeyspaceFlushes,
    WriteStopped,
    DelayedWriteRate,
    StallDelays,
    StallStops,
    LevelFiles(usize),
    Level0FilesLargestKeyspace,
    Snapshots,
    OldestSnapshotTime,
    WalBytes,
    PhysicalBytes,
    LiveTableFiles,
    DiskFreeBytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Gauge,
    /// Counts since the store was opened; it starts again at zero on reopen.
    Counter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Unit {
    Bytes,
    BytesPerSecond,
    Seconds,
    /// A number of things, or a flag of zero or one.
    Count,
}

/// One series of a metric: its labels in name order, and where its value comes from.
#[derive(Debug)]
pub(super) struct Series {
    pub(super) labels: &'static [(&'static str, &'static str)],
    pub(super) signal: Signal,
}

#[derive(Debug)]
pub(super) struct Metric {
    pub(super) name: &'static str,
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) unit: Unit,
    pub(super) kind: Kind,
    pub(super) help: &'static str,
    pub(super) group: Group,
    pub(super) series: &'static [Series],
}

macro_rules! single {
    ($signal:ident) => {
        &[Series {
            labels: &[],
            signal: Signal::$signal,
        }]
    };
}

macro_rules! level {
    ($text:literal, $level:literal) => {
        Series {
            labels: &[("level", $text)],
            signal: Signal::LevelFiles($level),
        }
    };
}

const fn engine(
    name: &'static str,
    unit: Unit,
    kind: Kind,
    series: &'static [Series],
    help: &'static str,
) -> Metric {
    Metric {
        name,
        unit,
        kind,
        help,
        group: Group::Engine,
        series,
    }
}

const fn files(
    name: &'static str,
    unit: Unit,
    series: &'static [Series],
    help: &'static str,
) -> Metric {
    Metric {
        name,
        unit,
        kind: Kind::Gauge,
        help,
        group: Group::Files,
        series,
    }
}

pub(super) const METRICS: &[Metric] = &[
    engine(
        "store_compaction_pending_bytes",
        Unit::Bytes,
        Kind::Gauge,
        single!(PendingCompactionBytes),
        "Estimate of the bytes compaction has yet to rewrite. Zero does not prove a quiet store.",
    ),
    engine(
        "store_entries_estimate",
        Unit::Count,
        Kind::Gauge,
        single!(EstimatedEntries),
        "Estimate of the engine entries held, not a count of nodes or edges. Overwrites inflate it, \
         and it can read 0 after deletes before compaction.",
    ),
    engine(
        "store_live_data_bytes_estimate",
        Unit::Bytes,
        Kind::Gauge,
        single!(EstimatedLiveBytes),
        "Estimate of the live data in table files. It runs low before compaction.",
    ),
    engine(
        "store_live_table_bytes",
        Unit::Bytes,
        Kind::Gauge,
        single!(LiveTableBytes),
        "Bytes of the table files of the current version.",
    ),
    engine(
        "store_held_table_bytes",
        Unit::Bytes,
        Kind::Gauge,
        single!(HeldTableBytes),
        "Bytes of every table file still held, older versions included.",
    ),
    engine(
        "store_stored_bytes",
        Unit::Bytes,
        Kind::Gauge,
        single!(StoredBytes),
        "Table files and memtables of the record, adjacency, index and counter keyspaces.",
    ),
    engine(
        "store_reclaimable_bytes_estimate",
        Unit::Bytes,
        Kind::Gauge,
        single!(ReclaimableBytes),
        "Estimate of the bytes a full compaction could free. It can be low after deletes and high \
         while files overlap.",
    ),
    engine(
        "store_compactions_running",
        Unit::Count,
        Kind::Gauge,
        single!(RunningCompactions),
        "Compactions running. Queued ones are not counted.",
    ),
    engine(
        "store_flushes_running",
        Unit::Count,
        Kind::Gauge,
        single!(RunningFlushes),
        "Flushes running. Queued ones are not counted.",
    ),
    engine(
        "store_keyspace_flushes_total",
        Unit::Count,
        Kind::Counter,
        single!(KeyspaceFlushes),
        "Flush attempts since open, failed ones included, counted once for each keyspace covered. \
         The recovery flush at open is excluded. Resets on reopen.",
    ),
    engine(
        "store_write_stopped",
        Unit::Count,
        Kind::Gauge,
        single!(WriteStopped),
        "1 while writes are stopped by backpressure. A background failure that refuses writes \
         leaves it 0.",
    ),
    engine(
        "store_write_delay_rate_bytes_per_second",
        Unit::BytesPerSecond,
        Kind::Gauge,
        single!(DelayedWriteRate),
        "Rate writes are delayed to by backpressure. It is 0 when none is delayed, and a stop alone \
         also reads 0: see store_write_stopped.",
    ),
    engine(
        "store_write_stalls_total",
        Unit::Count,
        Kind::Counter,
        &[
            Series {
                labels: &[("kind", "delay")],
                signal: Signal::StallDelays,
            },
            Series {
                labels: &[("kind", "stop")],
                signal: Signal::StallStops,
            },
        ],
        "Times a keyspace was set to delay or stop writes since open. One spell of delay can count \
         more than once. Resets on reopen.",
    ),
    engine(
        "store_level_files",
        Unit::Count,
        Kind::Gauge,
        &[
            level!("0", 0),
            level!("1", 1),
            level!("2", 2),
            level!("3", 3),
            level!("4", 4),
            level!("5", 5),
            level!("6", 6),
        ],
        "Table files at each level.",
    ),
    engine(
        "store_level0_files_largest_keyspace",
        Unit::Count,
        Kind::Gauge,
        single!(Level0FilesLargestKeyspace),
        "Most level-0 table files any one keyspace holds.",
    ),
    engine(
        "store_snapshots",
        Unit::Count,
        Kind::Gauge,
        single!(Snapshots),
        "Engine snapshots held.",
    ),
    engine(
        "store_oldest_snapshot_timestamp_seconds",
        Unit::Seconds,
        Kind::Gauge,
        single!(OldestSnapshotTime),
        "When the oldest snapshot held was taken, in Unix seconds. 0 means no snapshot is held: see \
         store_snapshots.",
    ),
    files(
        "store_wal_bytes",
        Unit::Bytes,
        single!(WalBytes),
        "Bytes of the write-ahead-log files, sampled by a walk; it can be low while files change.",
    ),
    files(
        "store_physical_bytes",
        Unit::Bytes,
        single!(PhysicalBytes),
        "Bytes of the files under the store directory, sampled by a walk; it can be low or high \
         while files change.",
    ),
    files(
        "store_sst_count",
        Unit::Count,
        single!(LiveTableFiles),
        "Table files of the current version.",
    ),
    files(
        "store_disk_free_bytes",
        Unit::Bytes,
        single!(DiskFreeBytes),
        "Bytes free to an unprivileged writer on the file system holding the store.",
    ),
];

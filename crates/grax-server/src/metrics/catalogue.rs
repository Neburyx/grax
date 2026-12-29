//! Every sampled metric: its name, unit, type, help and closed set of series.
//!
//! A help text says what a figure leaves out, so that an estimate or a count with a gap is never
//! read as exact.

use grax::{PressureState, StorageHealthState};
use grax_storage::{IndexState, JobKind, JobStatus, MemoryClassName, PressureKind};

use crate::readiness::{ObservedCondition, Readiness, Reason};
use crate::ServiceState;

/// The label value naming the engine. It is the one place the engine is named.
pub(super) const ENGINE: &str = "rocksdb";

/// The metrics that are not published: the engine or the platform has no figure for them.
pub(super) const UNIMPLEMENTED: &[&str] = &[
    "compaction_work_memory",
    "read_reservation_bytes",
    "pinned_bytes_outside_shared_cache",
    "native_memory_beyond_table_readers",
    "exact_engine_memory_peak",
    "replayed_log_volume",
    "recovery_flush_count",
    #[cfg(not(target_os = "linux"))]
    "process_resident_memory",
];

/// The figures that are sampled together and share an age.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Group {
    /// What the engine reports about itself.
    Engine,
    /// What a walk of the store directory finds.
    Files,
    /// What the index catalog and the job records say.
    Index,
    /// Figures of the process and of the open reads, which call no engine.
    Process,
    /// What the host's open of the store reported.
    Recovery,
    /// What the service's own polls of the store found.
    Health,
    /// The service's answer to whether it should be given work, taken at the scrape.
    Readiness,
    /// What the server's log counts.
    Log,
    /// The threads that statements are split over.
    QueryThreads,
}

impl Group {
    pub(super) const ALL: [Self; 9] = [
        Self::Engine,
        Self::Files,
        Self::Index,
        Self::Process,
        Self::Recovery,
        Self::Health,
        Self::Readiness,
        Self::Log,
        Self::QueryThreads,
    ];

    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Engine => "engine",
            Self::Files => "files",
            Self::Index => "index",
            Self::Process => "process",
            Self::Recovery => "recovery",
            Self::Health => "health",
            Self::Readiness => "readiness",
            Self::Log => "log",
            Self::QueryThreads => "query_threads",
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
    IndexGenerations(IndexState),
    IndexJobs(JobKind, JobStatus),
    BacklogGenerations,
    BacklogEntries,
    UnreadableCatalogRows,
    UnreadableJobRows,
    UnreadableCountRows,
    /// The constant 1 that says which kind of bound a memory class has.
    ClassInfo(MemoryClassName),
    ClassBound(MemoryClassName),
    ClassUsed(MemoryClassName),
    ClassSampledHighWater(MemoryClassName),
    ForegroundPeak,
    GovernorCeiling,
    GovernorInUse,
    GovernorPeak,
    QueryReserved,
    QueryReservedPeak,
    MemtableActive,
    MemtableUnflushed,
    MemtableRetained,
    ResidentBytes,
    PeakResidentBytes,
    OpenReads,
    OpenReadsMax,
    OldestReadAge,
    OldestSnapshotAge,
    RecoveryOpenTime,
    RecoveryLogBytes,
    /// One while the store's health is this one.
    HealthState(StorageHealthState),
    BackgroundErrors,
    /// One while the answer is this one.
    ReadinessIs(Readiness),
    /// One while this reason holds.
    ReasonHolds(Reason),
    ReadinessGeneration,
    /// One while the service is in this state.
    ServiceStateIs(ServiceState),
    /// One while this is the pressure that can be claimed, `None` for unknown.
    PressureIs(Option<PressureState>),
    /// One while the last poll found this health.
    ObservedHealth(StorageHealthState),
    /// One while the reason is held and its condition was last seen so.
    HoldObserved(Reason, ObservedCondition),
    HoldRemaining(Reason),
    ResidentOverCeiling,
    /// One while this bound of the memory pressure classification is raised.
    PressureRaised(PressureKind),
    DroppedLogRecords,
    LostLogLines,
    QueryThreadsInUse,
    QueryThreadsUnserved,
}

impl Signal {
    /// Whether its value comes from a read of the engine or the store that can fail, so that
    /// having it shows that the group's read worked. Configured bounds, the governor's counts and
    /// the use of the cache and write-buffer manager are there whatever else fails.
    pub(super) fn shows_a_read(self) -> bool {
        match self {
            // Table-reader memory is the one class use read from a property.
            Self::ClassUsed(class) | Self::ClassSampledHighWater(class) => {
                class == MemoryClassName::NativeOverhead
            }
            Self::ClassInfo(_)
            | Self::ClassBound(_)
            | Self::ForegroundPeak
            | Self::GovernorCeiling
            | Self::GovernorInUse
            | Self::GovernorPeak
            | Self::QueryReserved
            | Self::QueryReservedPeak
            | Self::PressureRaised(_) => false,
            _ => true,
        }
    }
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

macro_rules! generations {
    ($text:literal, $state:ident) => {
        Series {
            labels: &[("state", $text)],
            signal: Signal::IndexGenerations(IndexState::$state),
        }
    };
}

macro_rules! class {
    ($signal:ident, $class:literal, $name:ident) => {
        Series {
            labels: &[("class", $class)],
            signal: Signal::$signal(MemoryClassName::$name),
        }
    };
}

macro_rules! jobs {
    ($kind_text:literal, $kind:ident, $status_text:literal, $status:ident) => {
        Series {
            labels: &[("kind", $kind_text), ("status", $status_text)],
            signal: Signal::IndexJobs(JobKind::$kind, JobStatus::$status),
        }
    };
}

macro_rules! class_info {
    ($class:literal, $kind:literal, $name:ident) => {
        Series {
            labels: &[("class", $class), ("kind", $kind)],
            signal: Signal::ClassInfo(MemoryClassName::$name),
        }
    };
}

macro_rules! unreadable {
    ($text:literal, $signal:ident) => {
        Series {
            labels: &[("rows", $text)],
            signal: Signal::$signal,
        }
    };
}

macro_rules! health {
    ($text:literal, $state:ident) => {
        Series {
            labels: &[("state", $text)],
            signal: Signal::HealthState(StorageHealthState::$state),
        }
    };
}

macro_rules! pressure {
    ($text:literal, $kind:ident) => {
        Series {
            labels: &[("bound", $text)],
            signal: Signal::PressureRaised(PressureKind::$kind),
        }
    };
}

const fn gauge(
    group: Group,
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
        group,
        series,
    }
}

const fn indexes(name: &'static str, series: &'static [Series], help: &'static str) -> Metric {
    Metric {
        name,
        unit: Unit::Count,
        kind: Kind::Gauge,
        help,
        group: Group::Index,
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
    indexes(
        "store_index_generations",
        &[
            generations!("building", Building),
            generations!("online", Online),
            generations!("failed", Failed),
            generations!("dropping", Dropping),
        ],
        "Index generations by state. A replaced or dropped index stays until it is removed. No \
         value while a catalog row cannot be read.",
    ),
    indexes(
        "store_index_jobs",
        &[
            jobs!("create", Create, "building", Building),
            jobs!("create", Create, "online", Online),
            jobs!("create", Create, "failed", Failed),
            jobs!("create", Create, "cancelled", Cancelled),
            jobs!("create", Create, "dropping", Dropping),
            jobs!("create", Create, "removed", Removed),
            jobs!("drop", Drop, "building", Building),
            jobs!("drop", Drop, "online", Online),
            jobs!("drop", Drop, "failed", Failed),
            jobs!("drop", Drop, "cancelled", Cancelled),
            jobs!("drop", Drop, "dropping", Dropping),
            jobs!("drop", Drop, "removed", Removed),
        ],
        "Index job records held, by kind and status. Old finished records are pruned, so this is \
         not a count of jobs ever run. No value while a job record cannot be read.",
    ),
    indexes(
        "store_index_cleanup_backlog_generations",
        single!(BacklogGenerations),
        "Failed and dropping index generations still to be removed. No value while a catalog row \
         or an entry count cannot be read.",
    ),
    indexes(
        "store_index_cleanup_backlog_entries",
        single!(BacklogEntries),
        "Index entries held by failed and dropping generations, from their stored counts. No \
         value while a catalog row or an entry count cannot be read.",
    ),
    indexes(
        "store_index_unreadable_rows",
        &[
            unreadable!("catalog", UnreadableCatalogRows),
            unreadable!("count", UnreadableCountRows),
            unreadable!("job", UnreadableJobRows),
        ],
        "Index catalog rows, job records and entry counts that could not be read.",
    ),
    engine(
        "store_memory_class_info",
        Unit::Count,
        Kind::Gauge,
        &[
            class_info!("shared_cache", "capacity", SharedCache),
            class_info!("write_buffers", "soft_threshold", WriteBuffers),
            class_info!("foreground_write_batches", "configured_limit", ForegroundWriteBatches),
            class_info!("pinned_cache_pressure", "soft_capacity", PinnedCachePressure),
            class_info!("governed_read_reservations", "count_limit", GovernedReadReservations),
            class_info!("compaction_work", "none", CompactionWork),
            class_info!("native_overhead", "none", NativeOverhead),
        ],
        "1 for each class of memory, with the kind of its bound. A capacity or threshold is not a hard ceiling, and a count limit bounds no bytes. The configured limit of foreground write batches is on the logical write bytes of one transaction, not on what the class uses.",
    ),
    engine(
        "store_memory_bound_bytes",
        Unit::Bytes,
        Kind::Gauge,
        &[
            class!(ClassBound, "shared_cache", SharedCache),
            class!(ClassBound, "write_buffers", WriteBuffers),
            class!(ClassBound, "foreground_write_batches", ForegroundWriteBatches),
            class!(ClassBound, "pinned_cache_pressure", PinnedCachePressure),
        ],
        "The bound of each class that has one in bytes: see store_memory_class_info for what kind of bound it is. For foreground write batches it limits the logical write bytes of one transaction; the use is the whole write charge and can sit above it, and maintenance writes are exempt.",
    ),
    engine(
        "store_memory_bound_reads",
        Unit::Count,
        Kind::Gauge,
        &[
            class!(ClassBound, "governed_read_reservations", GovernedReadReservations),
        ],
        "The limit on open reads. It bounds no bytes.",
    ),
    engine(
        "store_memory_used_bytes",
        Unit::Bytes,
        Kind::Gauge,
        &[
            class!(ClassUsed, "shared_cache", SharedCache),
            class!(ClassUsed, "write_buffers", WriteBuffers),
            class!(ClassUsed, "foreground_write_batches", ForegroundWriteBatches),
            class!(ClassUsed, "pinned_cache_pressure", PinnedCachePressure),
            class!(ClassUsed, "native_overhead", NativeOverhead),
        ],
        "Bytes each class uses now. Rows overlap and are not added or subtracted: write buffers and pinned bytes are inside the shared cache. Pinned is what the cache cannot evict, pinned index and filter blocks and the write-buffer charges included; blocks alone have no figure of their own, and pinned bytes outside the cache are not counted. Native overhead holds table readers only. Foreground write batches are the whole write charge, the edge counters of a bulk ingest included.",
    ),
    engine(
        "store_memory_sampled_high_water_bytes",
        Unit::Bytes,
        Kind::Gauge,
        &[
            class!(ClassSampledHighWater, "shared_cache", SharedCache),
            class!(ClassSampledHighWater, "write_buffers", WriteBuffers),
            class!(ClassSampledHighWater, "pinned_cache_pressure", PinnedCachePressure),
            class!(ClassSampledHighWater, "native_overhead", NativeOverhead),
        ],
        "Largest use sampled since the service started. A spike between two samples is missed. Pinned and native overhead leave part uncounted.",
    ),
    engine(
        "store_memory_peak_bytes",
        Unit::Bytes,
        Kind::Gauge,
        &[
            Series {
                labels: &[("class", "foreground_write_batches")],
                signal: Signal::ForegroundPeak,
            },
        ],
        "Largest charge the class has held since the store was opened, counted at each reservation.",
    ),
    engine(
        "store_memory_ceiling_bytes",
        Unit::Bytes,
        Kind::Gauge,
        single!(GovernorCeiling),
        "The ceiling of the memory governor.",
    ),
    engine(
        "store_memory_governed_bytes",
        Unit::Bytes,
        Kind::Gauge,
        single!(GovernorInUse),
        "Bytes reserved in the memory governor, fixed floors included.",
    ),
    engine(
        "store_memory_governed_peak_bytes",
        Unit::Bytes,
        Kind::Gauge,
        single!(GovernorPeak),
        "Largest total reserved in the governor since the store was opened.",
    ),
    engine(
        "store_query_reserved_bytes",
        Unit::Bytes,
        Kind::Gauge,
        single!(QueryReserved),
        "Bytes the governor holds for queries, open read cursors included among other things.",
    ),
    engine(
        "store_query_reserved_peak_bytes",
        Unit::Bytes,
        Kind::Gauge,
        single!(QueryReservedPeak),
        "Largest charge for queries since the store was opened.",
    ),
    engine(
        "store_memtable_active_bytes",
        Unit::Bytes,
        Kind::Gauge,
        single!(MemtableActive),
        "Bytes in the memtables being written to, as the engine estimates.",
    ),
    engine(
        "store_memtable_unflushed_bytes",
        Unit::Bytes,
        Kind::Gauge,
        single!(MemtableUnflushed),
        "Bytes in the active and not yet flushed memtables, as the engine estimates.",
    ),
    engine(
        "store_memtable_retained_bytes",
        Unit::Bytes,
        Kind::Gauge,
        single!(MemtableRetained),
        "Bytes in all memtables, flushed ones kept for conflict checking included, as the engine estimates.",
    ),
    gauge(
        Group::Process,
        "store_process_resident_bytes",
        Unit::Bytes,
        single!(ResidentBytes),
        "Resident memory of the whole process, not of the store alone.",
    ),
    gauge(
        Group::Process,
        "store_process_resident_peak_bytes",
        Unit::Bytes,
        single!(PeakResidentBytes),
        "Largest resident memory the process has had. It is the process's peak, not the store's.",
    ),
    gauge(
        Group::Process,
        "store_open_reads",
        Unit::Count,
        single!(OpenReads),
        "Reads open now.",
    ),
    gauge(
        Group::Process,
        "store_open_reads_max",
        Unit::Count,
        single!(OpenReadsMax),
        "The configured limit on open reads.",
    ),
    gauge(
        Group::Process,
        "store_oldest_read_age_seconds",
        Unit::Seconds,
        single!(OldestReadAge),
        "Age of the oldest read open. 0 means none is open: see store_open_reads.",
    ),
    engine(
        "store_oldest_snapshot_age_seconds",
        Unit::Seconds,
        Kind::Gauge,
        single!(OldestSnapshotAge),
        "Age in whole seconds of the oldest engine snapshot held, derived from the wall clock. 0 \
         means none is held, or one under a second old: see store_snapshots.",
    ),
    gauge(
        Group::Recovery,
        "store_recovery_open_seconds",
        Unit::Seconds,
        single!(RecoveryOpenTime),
        "How long the engine's open of the store took, replay of the log included. The group's age \
         is the time since it was reported and grows for as long as the service runs.",
    ),
    gauge(
        Group::Recovery,
        "store_recovery_log_bytes_before_open",
        Unit::Bytes,
        single!(RecoveryLogBytes),
        "Bytes of write-ahead-log files just before the host's open: a proxy for what replay may \
         have had to read, not what was replayed.",
    ),
    gauge(
        Group::Health,
        "store_health_state",
        Unit::Count,
        &[
            health!("healthy", Healthy),
            health!("stalled", Stalled),
            health!("unknown", Unknown),
            health!("write_unavailable", WriteUnavailable),
            health!("failed", Failed),
        ],
        "1 for the store's health, 0 for every other state. When the polls stop it turns unknown, \
         unless a failure is on record. The group's age is that of the last poll.",
    ),
    gauge(
        Group::Health,
        "store_background_errors",
        Unit::Count,
        single!(BackgroundErrors),
        "The engine's count of background errors since open, on the default keyspace only. It is \
         not a health state. It keeps its last value when the polls stop: see the group's age.",
    ),
    gauge(
        Group::Process,
        "store_resident_over_memory_ceiling",
        Unit::Count,
        single!(ResidentOverCeiling),
        "1 while the process's resident memory is above the memory ceiling. It does not change readiness.",
    ),
    gauge(
        Group::Readiness,
        "store_readiness",
        Unit::Count,
        &[
            Series {
                labels: &[("state", "ready")],
                signal: Signal::ReadinessIs(Readiness::Ready),
            },
            Series {
                labels: &[("state", "degraded")],
                signal: Signal::ReadinessIs(Readiness::Degraded),
            },
            Series {
                labels: &[("state", "not_ready")],
                signal: Signal::ReadinessIs(Readiness::NotReady),
            },
        ],
        "1 for the answer to whether the service should be given work, 0 for the others.",
    ),
    gauge(
        Group::Readiness,
        "store_readiness_reason",
        Unit::Count,
        &[
            Series {
                labels: &[("reason", "lifecycle_failed")],
                signal: Signal::ReasonHolds(Reason::LifecycleFailed),
            },
            Series {
                labels: &[("reason", "stopped")],
                signal: Signal::ReasonHolds(Reason::Stopped),
            },
            Series {
                labels: &[("reason", "stopping")],
                signal: Signal::ReasonHolds(Reason::Stopping),
            },
            Series {
                labels: &[("reason", "draining")],
                signal: Signal::ReasonHolds(Reason::Draining),
            },
            Series {
                labels: &[("reason", "storage_failed")],
                signal: Signal::ReasonHolds(Reason::StorageFailed),
            },
            Series {
                labels: &[("reason", "write_unavailable")],
                signal: Signal::ReasonHolds(Reason::WriteUnavailable),
            },
            Series {
                labels: &[("reason", "write_check_failing")],
                signal: Signal::ReasonHolds(Reason::WriteCheckFailing),
            },
            Series {
                labels: &[("reason", "read_check_failing")],
                signal: Signal::ReasonHolds(Reason::ReadCheckFailing),
            },
            Series {
                labels: &[("reason", "storage_unknown")],
                signal: Signal::ReasonHolds(Reason::StorageUnknown),
            },
            Series {
                labels: &[("reason", "maintenance")],
                signal: Signal::ReasonHolds(Reason::Maintenance),
            },
            Series {
                labels: &[("reason", "writer_stopped")],
                signal: Signal::ReasonHolds(Reason::WriterStopped),
            },
            Series {
                labels: &[("reason", "scheduler_stopped")],
                signal: Signal::ReasonHolds(Reason::SchedulerStopped),
            },
            Series {
                labels: &[("reason", "stalled")],
                signal: Signal::ReasonHolds(Reason::Stalled),
            },
            Series {
                labels: &[("reason", "memory_pressure")],
                signal: Signal::ReasonHolds(Reason::MemoryPressure),
            },
            Series {
                labels: &[("reason", "scheduler_failing")],
                signal: Signal::ReasonHolds(Reason::SchedulerFailing),
            },
        ],
        "1 for each condition that holds against readiness.",
    ),
    gauge(
        Group::Readiness,
        "store_readiness_generation",
        Unit::Count,
        single!(ReadinessGeneration),
        "Rises whenever the answer differs from the one before it, the time left of a hold included.",
    ),
    gauge(
        Group::Readiness,
        "store_service_state",
        Unit::Count,
        &[
            Series {
                labels: &[("state", "running")],
                signal: Signal::ServiceStateIs(ServiceState::Running),
            },
            Series {
                labels: &[("state", "draining")],
                signal: Signal::ServiceStateIs(ServiceState::Draining),
            },
            Series {
                labels: &[("state", "stopping")],
                signal: Signal::ServiceStateIs(ServiceState::Stopping),
            },
            Series {
                labels: &[("state", "stopped")],
                signal: Signal::ServiceStateIs(ServiceState::Stopped),
            },
            Series {
                labels: &[("state", "failed")],
                signal: Signal::ServiceStateIs(ServiceState::Failed),
            },
        ],
        "1 for the service's state, 0 for every other state.",
    ),
    gauge(
        Group::Readiness,
        "store_memory_pressure",
        Unit::Count,
        &[
            Series {
                labels: &[("state", "clear")],
                signal: Signal::PressureIs(Some(PressureState::Normal)),
            },
            Series {
                labels: &[("state", "pressured")],
                signal: Signal::PressureIs(Some(PressureState::Pressure)),
            },
            Series {
                labels: &[("state", "unknown")],
                signal: Signal::PressureIs(None),
            },
        ],
        "1 for the memory pressure that can be claimed. A clear reading that is no longer current counts as unknown.",
    ),
    gauge(
        Group::Readiness,
        "store_observed_storage_health",
        Unit::Count,
        &[
            Series {
                labels: &[("state", "healthy")],
                signal: Signal::ObservedHealth(StorageHealthState::Healthy),
            },
            Series {
                labels: &[("state", "stalled")],
                signal: Signal::ObservedHealth(StorageHealthState::Stalled),
            },
            Series {
                labels: &[("state", "unknown")],
                signal: Signal::ObservedHealth(StorageHealthState::Unknown),
            },
            Series {
                labels: &[("state", "write_unavailable")],
                signal: Signal::ObservedHealth(StorageHealthState::WriteUnavailable),
            },
            Series {
                labels: &[("state", "failed")],
                signal: Signal::ObservedHealth(StorageHealthState::Failed),
            },
        ],
        "1 for the health the last poll found, however old: see store_health_state for the health that still holds.",
    ),
    gauge(
        Group::Readiness,
        "store_readiness_hold_condition_observed",
        Unit::Count,
        &[
            Series {
                labels: &[("condition", "stalled"), ("observed", "absent")],
                signal: Signal::HoldObserved(Reason::Stalled, ObservedCondition::Absent),
            },
            Series {
                labels: &[("condition", "stalled"), ("observed", "unknown")],
                signal: Signal::HoldObserved(Reason::Stalled, ObservedCondition::Unknown),
            },
            Series {
                labels: &[("condition", "memory_pressure"), ("observed", "absent")],
                signal: Signal::HoldObserved(Reason::MemoryPressure, ObservedCondition::Absent),
            },
            Series {
                labels: &[("condition", "memory_pressure"), ("observed", "unknown")],
                signal: Signal::HoldObserved(Reason::MemoryPressure, ObservedCondition::Unknown),
            },
        ],
        "For a condition that still counts though it is no longer seen: 1 for how it was last seen. No series otherwise.",
    ),
    gauge(
        Group::Readiness,
        "store_readiness_hold_remaining_seconds",
        Unit::Seconds,
        &[
            Series {
                labels: &[("condition", "stalled")],
                signal: Signal::HoldRemaining(Reason::Stalled),
            },
            Series {
                labels: &[("condition", "memory_pressure")],
                signal: Signal::HoldRemaining(Reason::MemoryPressure),
            },
        ],
        "How much longer a held condition must be seen to be clear. No series for one not held.",
    ),
    engine(
        "store_memory_pressure_raised",
        Unit::Count,
        Kind::Gauge,
        &[
            pressure!("governed", GovernedUsage),
            pressure!("write_buffers", WriteBufferUsage),
            pressure!("cache", CacheUsage),
            pressure!("pinned", PinnedUsage),
        ],
        "1 while usage is at (governed) or above (the others) this database's configured share of \
         the bound: the governor's ceiling, the write-buffer limit, or the cache capacity for the \
         cache and for its pinned bytes. Sampled, so it can lag the health route.",
    ),
    Metric {
        name: "store_log_records_dropped_total",
        unit: Unit::Count,
        kind: Kind::Counter,
        help: "Records the server's log dropped, its queue being full or closed, since the log was \
               installed. Only a server that installed the log reports it.",
        group: Group::Log,
        series: single!(DroppedLogRecords),
    },
    Metric {
        name: "store_log_write_failures_total",
        unit: Unit::Count,
        kind: Kind::Counter,
        help: "Lines lost by the server's log file since the log was installed; 0 where the log \
               goes to a stream. Only a server that installed the log reports it.",
        group: Group::Log,
        series: single!(LostLogLines),
    },
    Metric {
        name: "store_query_extra_threads_in_use",
        unit: Unit::Count,
        kind: Kind::Gauge,
        help: "Threads that statements hold now beside their own, of query.extra_threads. Only a \
               server with query.threads above 1 reports it.",
        group: Group::QueryThreads,
        series: single!(QueryThreadsInUse),
    },
    Metric {
        name: "store_query_splits_without_threads_total",
        unit: Unit::Count,
        kind: Kind::Counter,
        help: "Statements since the service started that could have been split and ran on one \
               thread, too few extra threads being free. A statement not to be split is not counted. Only a server \
               with query.threads above 1 reports it.",
        group: Group::QueryThreads,
        series: single!(QueryThreadsUnserved),
    },
];

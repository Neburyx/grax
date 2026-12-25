//! The one thread that reads the store's figures into the registry, on a fixed schedule.
//!
//! A read can wait on the engine's mutex or walk many rows, so no scrape and no async worker makes
//! it. The thread makes one read at a time, and holds the database only while it reads. A read
//! that does not return holds up every later one; the registry shows its group as timed out.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{self, Receiver, RecvTimeoutError, Sender},
    Arc, Mutex, MutexGuard, OnceLock, PoisonError,
};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use grax_core::MemoryGovernor;
use grax_storage::{
    resident_size, Availability, ConformanceSample, Database, Figure, IndexState, IndexSummary,
    IndexSummaryUnavailable, MeasurementAvailability, MemoryAccounting, StorageError,
    StoreFileSignals, StoreSignals,
};

use super::catalogue::{Group, Signal};
use super::memory::memory_reading;
use super::registry::{Reading, Reason, Registry};
use crate::read_executor::{ActiveServiceGuardCell, DatabaseCell};
use crate::readiness::ReadinessSnapshot;

/// The groups the thread reads. Recovery is written by the host, and health is taken from the
/// readiness answer at each render.
pub(super) const SAMPLED: [Group; 4] = [Group::Engine, Group::Files, Group::Index, Group::Process];

/// The time between the starts of two reads of each group, in the order of [`SAMPLED`]. A walk
/// of the store directory costs more the more files there are, and a walk of the index rows more
/// the more rows there are, so both run less often.
const INTERVALS: [Duration; SAMPLED.len()] = [
    Duration::from_secs(10),
    Duration::from_secs(60),
    Duration::from_secs(30),
    Duration::from_secs(10),
];

/// The most catalog rows and job records, together, that one read of the index group walks. The
/// read has no other bound on how long it holds its snapshot.
const INDEX_ROW_BUDGET: u64 = 100_000;

/// The index rows are walked only for someone who reads the figures: the walk takes one of the
/// store's counted read slots. Until a first scrape, this is how often the thread asks again.
const UNSCRAPED_RECHECK: Duration = Duration::from_secs(1);

/// How old a read may be for a dropped service to still wait it out.
const DROP_GRACE: Duration = Duration::from_secs(1);

/// What a test runs inside each read of the next service started on its thread.
#[cfg(test)]
type SampleHook = Box<dyn FnMut() + Send>;

#[cfg(test)]
thread_local! {
    static PLANTED_HOOK: std::cell::Cell<Option<SampleHook>> = const { std::cell::Cell::new(None) };
    static PLANTED_LIMIT: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) };
}

/// Run `hook` inside each read, while it holds the database, and give the join `limit`.
#[cfg(test)]
pub(crate) fn plant_sample_hook(hook: impl FnMut() + Send + 'static, limit: Duration) {
    PLANTED_HOOK.set(Some(Box::new(hook)));
    PLANTED_LIMIT.set(Some(limit));
}

struct Running {
    stop: Sender<()>,
    /// Closed once the thread has ended.
    ended: Receiver<()>,
    thread: JoinHandle<()>,
}

/// The registry of one service and the thread that fills it.
pub(crate) struct Sampler {
    registry: Arc<Registry>,
    /// How long after the stop was asked for a join may wait.
    join_limit: Duration,
    stopped_at: OnceLock<Instant>,
    /// A join has waited its limit: a drop does not wait again.
    gave_up: AtomicBool,
    running: Mutex<Option<Running>>,
    /// The figures have been asked for at least once.
    scraped: Arc<AtomicBool>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Sampler {
    /// A sampler that has not started: every series is not sampled.
    pub(crate) fn new(join_limit: Duration) -> Arc<Self> {
        #[cfg(test)]
        let join_limit = PLANTED_LIMIT.take().unwrap_or(join_limit);
        Arc::new(Sampler {
            registry: Arc::new(Registry::new()),
            join_limit,
            stopped_at: OnceLock::new(),
            gave_up: AtomicBool::new(false),
            running: Mutex::new(None),
            scraped: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Start sampling the database of a service.
    pub(crate) fn watch(
        &self,
        database: DatabaseCell,
        guard: ActiveServiceGuardCell,
    ) -> std::io::Result<()> {
        let registry = Arc::clone(&self.registry);
        let scraped = Arc::clone(&self.scraped);
        let wanted = move |group| group != Group::Index || scraped.load(Ordering::Relaxed);
        #[cfg(test)]
        let mut hook = PLANTED_HOOK.take();
        self.start_when(INTERVALS, wanted, move |group, began| {
            // Held for this read only, and counted by the release like any reader.
            let Some((db, _share)) = database.acquire(&guard) else {
                return false;
            };
            #[cfg(test)]
            if let Some(hook) = &mut hook {
                hook();
            }
            if group == Group::Index {
                publish_index(&registry, db.index_summary(INDEX_ROW_BUDGET), began);
            } else {
                sample(&registry, db.storage(), group, began);
            }
            true
        })
    }

    /// [`start_when`](Self::start_when) with every group wanted.
    #[cfg(test)]
    pub(super) fn start(
        &self,
        intervals: [Duration; SAMPLED.len()],
        read: impl FnMut(Group, Instant) -> bool + Send + 'static,
    ) -> std::io::Result<()> {
        self.start_when(intervals, |_| true, read)
    }

    /// Start the thread, which calls `read` for one group at a time until it returns false or the
    /// sampler is stopped. A group that is due but not `wanted` is not read, and is asked about
    /// again shortly. A `read` that panics fails its group.
    fn start_when(
        &self,
        intervals: [Duration; SAMPLED.len()],
        wanted: impl Fn(Group) -> bool + Send + 'static,
        mut read: impl FnMut(Group, Instant) -> bool + Send + 'static,
    ) -> std::io::Result<()> {
        let (stop, stopped) = mpsc::channel();
        let (alive, ended) = mpsc::channel::<()>();
        let registry = Arc::clone(&self.registry);
        let thread = std::thread::Builder::new()
            .name("grax-metrics-sample".to_owned())
            .spawn(move || {
                let _alive = alive;
                let mut due = [Instant::now(); SAMPLED.len()];
                loop {
                    let next = (0..SAMPLED.len())
                        .min_by_key(|&next| due[next])
                        .unwrap_or(0);
                    let group = SAMPLED[next];
                    let wait = due[next].saturating_duration_since(Instant::now());
                    // Also sees a stop when nothing is left to wait for.
                    if stopped.recv_timeout(wait) != Err(RecvTimeoutError::Timeout) {
                        return;
                    }
                    let began = Instant::now();
                    if !wanted(group) {
                        due[next] = began + UNSCRAPED_RECHECK;
                        continue;
                    }
                    due[next] = began + intervals[next];
                    registry.begin(group, began);
                    let outcome = catch_unwind(AssertUnwindSafe(|| read(group, began)));
                    // A read that published nothing is not left marked. A failure clears the mark as
                    // it withdraws the values, so no scrape sees the old ones between the two.
                    match outcome {
                        Ok(true) => registry.end(group),
                        Ok(false) => return registry.end(group),
                        Err(_) => registry.fail(group, Reason::ReadFailed),
                    }
                }
            })?;
        *locked(&self.running) = Some(Running {
            stop,
            ended,
            thread,
        });
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn registry(&self) -> &Registry {
        &self.registry
    }

    /// The exposition of what has been sampled and of what `readiness` answers. Waits on no read.
    pub(crate) fn scrape(&self, now: Instant, readiness: &ReadinessSnapshot) -> String {
        self.scraped.store(true, Ordering::Relaxed);
        self.registry.render_with(now, Some(readiness))
    }

    /// [`scrape`](Self::scrape) without an answer.
    #[cfg(test)]
    pub(crate) fn render(&self, now: Instant) -> String {
        self.scraped.store(true, Ordering::Relaxed);
        self.registry.render(now)
    }

    /// Records what the open of the store reported.
    pub(crate) fn record_recovery(
        &self,
        elapsed: Duration,
        log_bytes: MeasurementAvailability<u64>,
    ) {
        publish_recovery(&self.registry, elapsed, log_bytes);
    }

    /// Ask the thread to end, without waiting for it. No read starts after it has seen this.
    pub(crate) fn stop(&self) {
        self.stopped_at.get_or_init(Instant::now);
        // A join holds this lock only after a stop has been sent.
        if let Ok(running) = self.running.try_lock() {
            if let Some(running) = &*running {
                let _ = running.stop.send(());
            }
        }
    }

    /// Stop and wait for the thread, until the limit after the stop was first asked for. A read
    /// that is still in the engine then is left running, with its hold on the database. False if
    /// the thread has not ended.
    pub(crate) fn join(&self) -> bool {
        self.stop();
        let asked = *self.stopped_at.get_or_init(Instant::now);
        let ended = self.collect(self.join_limit.saturating_sub(asked.elapsed()));
        if !ended {
            self.gave_up.store(true, Ordering::SeqCst);
        }
        ended
    }

    /// Wait at most `wait` for the thread to end.
    fn collect(&self, wait: Duration) -> bool {
        let mut running = locked(&self.running);
        let Some(thread) = &*running else {
            return true;
        };
        if thread.ended.recv_timeout(wait) != Err(RecvTimeoutError::Disconnected) {
            return false;
        }
        if let Some(ended) = running.take() {
            // Every read's panic is caught inside the thread.
            let _ = ended.thread.join();
        }
        true
    }
}

impl Drop for Sampler {
    fn drop(&mut self) {
        self.stop();
        if self.gave_up.load(Ordering::SeqCst) {
            return;
        }
        let under_way = self.registry.reading_since();
        let age = under_way.map_or(Duration::ZERO, |since| since.elapsed());
        self.collect(DROP_GRACE.saturating_sub(age));
    }
}

/// Reads the figures of `group` from `store` and publishes them as observed at `began`.
pub(super) fn sample(registry: &Registry, store: &Database, group: Group, began: Instant) {
    match group {
        Group::Engine => {
            let signals = store.store_signals();
            let accounting = store.memory_accounting();
            publish_engine(registry, began, &signals, &accounting, store.governor());
        }
        Group::Files => {
            let signals = store.store_file_signals();
            registry.publish(group, began, |signal| file_reading(&signals, signal));
        }
        Group::Index => publish_index(registry, store.index_summary(INDEX_ROW_BUDGET), began),
        Group::Process => {
            // Read once, so that the figure and its comparison with the ceiling agree.
            let resident = reading(&resident_size());
            let cap = store.governor().cap();
            registry.publish(group, began, |signal| {
                process_reading(store, resident, cap, signal)
            });
        }
        // Not sampled.
        Group::Recovery | Group::Health | Group::Readiness => {}
    }
}

/// Whether a resident size that was read is above `ceiling`. One that was not read stays so.
pub(super) fn over_ceiling(resident: Reading, ceiling: usize) -> Reading {
    match resident {
        Reading::Value(bytes) => {
            let ceiling = u64::try_from(ceiling).unwrap_or(u64::MAX);
            Reading::Value(u64::from(bytes > ceiling))
        }
        unread => unread,
    }
}

fn process_reading(store: &Database, resident: Reading, cap: usize, signal: Signal) -> Reading {
    match signal {
        Signal::ResidentBytes => resident,
        Signal::ResidentOverCeiling => over_ceiling(resident, cap),
        Signal::PeakResidentBytes => reading(&ConformanceSample::peak_resident_size()),
        Signal::OpenReads => Reading::Value(store.open_read_txn_count()),
        Signal::OpenReadsMax => Reading::Value(store.max_open_read_txns()),
        Signal::OldestReadAge => {
            let age = store.oldest_read_age().unwrap_or_default();
            Reading::Millis(u64::try_from(age.as_millis()).unwrap_or(u64::MAX))
        }
        _ => Reading::Unavailable(Reason::NotSampled),
    }
}

/// The age at `now`, in Unix seconds, of the oldest of `count` snapshots, the first of which was
/// taken at `oldest`. A time ahead of `now` gives no age.
pub(super) fn snapshot_age(count: &Figure<u64>, oldest: &Figure<u64>, now: Option<u64>) -> Reading {
    let (count, oldest) = match (reading(count), reading(oldest)) {
        (Reading::Value(count), Reading::Value(oldest)) => (count, oldest),
        (Reading::Value(_), unavailable) | (unavailable, _) => return unavailable,
    };
    if count == 0 || oldest == 0 {
        return Reading::Value(0);
    }
    now.and_then(|now| now.checked_sub(oldest))
        .map_or(Reading::Unavailable(Reason::ReadFailed), Reading::Value)
}

pub(super) fn publish_recovery(
    registry: &Registry,
    elapsed: Duration,
    log_bytes: MeasurementAvailability<u64>,
) {
    registry.publish(Group::Recovery, Instant::now(), |signal| match signal {
        Signal::RecoveryOpenTime => {
            Reading::Millis(u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        }
        Signal::RecoveryLogBytes => match log_bytes {
            MeasurementAvailability::Available(bytes) => Reading::Value(bytes),
            MeasurementAvailability::Unavailable => Reading::Unavailable(Reason::ReadFailed),
        },
        _ => Reading::Unavailable(Reason::NotSampled),
    });
}

/// Publishes a summary of the index rows as observed at `began`. Without a summary the group fails
/// as a whole and keeps the time of its last observation.
pub(super) fn publish_index(
    registry: &Registry,
    summary: Result<IndexSummary, IndexSummaryUnavailable>,
    began: Instant,
) {
    match summary {
        Ok(summary) => registry.publish(Group::Index, began, |signal| {
            index_reading(&summary, signal)
        }),
        Err(IndexSummaryUnavailable::RowBudget { .. }) => {
            registry.fail(Group::Index, Reason::RowBudget);
        }
        Err(IndexSummaryUnavailable::Read(StorageError::Busy { .. })) => {
            registry.fail(Group::Index, Reason::Busy);
        }
        Err(IndexSummaryUnavailable::Read(_)) => registry.fail(Group::Index, Reason::ReadFailed),
    }
}

/// A figure the summary leaves out is unavailable, never zero.
fn index_reading(summary: &IndexSummary, signal: Signal) -> Reading {
    let value = match signal {
        Signal::IndexGenerations(state) => summary.generations.map(|counts| match state {
            IndexState::Building => counts.building,
            IndexState::Online => counts.online,
            IndexState::Failed => counts.failed,
            IndexState::Dropping => counts.dropping,
        }),
        Signal::IndexJobs(kind, status) => summary.jobs.map(|counts| counts.get(kind, status)),
        Signal::BacklogGenerations => summary.backlog.map(|backlog| backlog.generations),
        Signal::BacklogEntries => summary.backlog.map(|backlog| backlog.entries),
        Signal::UnreadableCatalogRows => Some(summary.unreadable_catalog_rows),
        Signal::UnreadableJobRows => Some(summary.unreadable_job_rows),
        Signal::UnreadableCountRows => Some(summary.unreadable_count_rows),
        _ => return Reading::Unavailable(Reason::NotSampled),
    };
    value.map_or(Reading::Unavailable(Reason::UnreadableRows), Reading::Value)
}

/// Publishes one read of the engine group, observed at `began`.
pub(super) fn publish_engine(
    registry: &Registry,
    began: Instant,
    signals: &StoreSignals,
    accounting: &Result<MemoryAccounting, StorageError>,
    governor: &MemoryGovernor,
) {
    registry.publish(Group::Engine, began, |signal| {
        memory_reading(accounting, governor, &registry.high_water, signal)
            .unwrap_or_else(|| engine_reading(signals, signal))
    });
}

pub(super) fn reading<T: Copy + Into<u64>>(figure: &Figure<T>) -> Reading {
    match figure {
        Ok(Availability::Available(value)) => Reading::Value((*value).into()),
        Ok(Availability::NotExposed(_)) => Reading::Unavailable(Reason::UnsupportedPlatform),
        Err(_) => Reading::Unavailable(Reason::ReadFailed),
    }
}

fn engine_reading(signals: &StoreSignals, signal: Signal) -> Reading {
    match signal {
        Signal::PendingCompactionBytes => reading(&signals.pending_compaction_bytes),
        Signal::EstimatedEntries => reading(&signals.estimated_entries),
        Signal::EstimatedLiveBytes => reading(&signals.estimated_live_bytes),
        Signal::LiveTableBytes => reading(&signals.live_table_bytes),
        Signal::HeldTableBytes => reading(&signals.total_table_bytes),
        Signal::StoredBytes => reading(&signals.stored_bytes),
        Signal::ReclaimableBytes => reading(&signals.reclaimable_estimate_bytes),
        Signal::RunningCompactions => reading(&signals.running_compactions),
        Signal::RunningFlushes => reading(&signals.running_flushes),
        Signal::KeyspaceFlushes => reading(&signals.keyspace_flushes),
        Signal::WriteStopped => reading(&signals.write_stopped),
        Signal::DelayedWriteRate => reading(&signals.delayed_write_rate),
        Signal::StallDelays => reading(&signals.stall_delays),
        Signal::StallStops => reading(&signals.stall_stops),
        Signal::LevelFiles(level) => signals
            .level_files
            .get(level)
            .map_or(Reading::Unavailable(Reason::NotSampled), reading),
        Signal::Level0FilesLargestKeyspace => reading(&signals.level0_files_largest_keyspace),
        Signal::Snapshots => reading(&signals.snapshot_count),
        Signal::OldestSnapshotTime => reading(&signals.oldest_snapshot_unix_seconds),
        Signal::OldestSnapshotAge => snapshot_age(
            &signals.snapshot_count,
            &signals.oldest_snapshot_unix_seconds,
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()
                .map(|now| now.as_secs()),
        ),
        Signal::WalBytes
        | Signal::PhysicalBytes
        | Signal::LiveTableFiles
        | Signal::DiskFreeBytes
        | Signal::IndexGenerations(_)
        | Signal::IndexJobs(..)
        | Signal::BacklogGenerations
        | Signal::BacklogEntries
        | Signal::UnreadableCatalogRows
        | Signal::UnreadableJobRows
        | Signal::UnreadableCountRows
        | Signal::ResidentBytes
        | Signal::PeakResidentBytes
        | Signal::OpenReads
        | Signal::OpenReadsMax
        | Signal::OldestReadAge
        | Signal::RecoveryOpenTime
        | Signal::RecoveryLogBytes
        | Signal::HealthState(_)
        | Signal::BackgroundErrors => Reading::Unavailable(Reason::NotSampled),
        // Read by `memory_reading`.
        Signal::ClassInfo(_)
        | Signal::ClassBound(_)
        | Signal::ClassUsed(_)
        | Signal::ClassSampledHighWater(_)
        | Signal::ForegroundPeak
        | Signal::GovernorCeiling
        | Signal::GovernorInUse
        | Signal::GovernorPeak
        | Signal::QueryReserved
        | Signal::QueryReservedPeak
        | Signal::MemtableActive
        | Signal::MemtableUnflushed
        | Signal::MemtableRetained => Reading::Unavailable(Reason::NotSampled),
    }
}

fn file_reading(signals: &StoreFileSignals, signal: Signal) -> Reading {
    match signal {
        Signal::WalBytes => reading(&signals.wal_bytes),
        Signal::PhysicalBytes => reading(&signals.physical_bytes),
        Signal::LiveTableFiles => reading(&signals.live_table_files),
        Signal::DiskFreeBytes => reading(&signals.disk_free_bytes),
        Signal::PendingCompactionBytes
        | Signal::EstimatedEntries
        | Signal::EstimatedLiveBytes
        | Signal::LiveTableBytes
        | Signal::HeldTableBytes
        | Signal::StoredBytes
        | Signal::ReclaimableBytes
        | Signal::RunningCompactions
        | Signal::RunningFlushes
        | Signal::KeyspaceFlushes
        | Signal::WriteStopped
        | Signal::DelayedWriteRate
        | Signal::StallDelays
        | Signal::StallStops
        | Signal::LevelFiles(_)
        | Signal::Level0FilesLargestKeyspace
        | Signal::Snapshots
        | Signal::OldestSnapshotTime
        | Signal::OldestSnapshotAge
        | Signal::IndexGenerations(_)
        | Signal::IndexJobs(..)
        | Signal::BacklogGenerations
        | Signal::BacklogEntries
        | Signal::UnreadableCatalogRows
        | Signal::UnreadableJobRows
        | Signal::UnreadableCountRows
        | Signal::ClassInfo(_)
        | Signal::ClassBound(_)
        | Signal::ClassUsed(_)
        | Signal::ClassSampledHighWater(_)
        | Signal::ForegroundPeak
        | Signal::GovernorCeiling
        | Signal::GovernorInUse
        | Signal::GovernorPeak
        | Signal::QueryReserved
        | Signal::QueryReservedPeak
        | Signal::MemtableActive
        | Signal::MemtableUnflushed
        | Signal::MemtableRetained
        | Signal::ResidentBytes
        | Signal::PeakResidentBytes
        | Signal::OpenReads
        | Signal::OpenReadsMax
        | Signal::OldestReadAge
        | Signal::RecoveryOpenTime
        | Signal::RecoveryLogBytes
        | Signal::HealthState(_)
        | Signal::BackgroundErrors => Reading::Unavailable(Reason::NotSampled),
    }
}

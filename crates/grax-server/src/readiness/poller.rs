//! Watches the store while a service runs, and keeps the answer to whether it should be given work.
//!
//! One thread makes the engine calls of a poll, one poll at a time. A second asks for the polls and
//! publishes the answer, so that a call which hangs stops neither.

use std::future::Future;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{self, Receiver, RecvTimeoutError, Sender},
    Arc, Mutex, MutexGuard, OnceLock, PoisonError,
};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use grax::{
    Database, PressureState, SchedulerObservation, SchedulerState, StallSignal, StorageHealthState,
};
use grax_storage::{StorageError, StoreReadCheck, StoreWriteCheck};
use tokio::sync::watch;

use super::{
    assess, assess_over_time, health_name, reason_names, Evaluation, Holds, Limits, Observation,
    ReadCheckOutcome, Readiness, Reason, StorageReading, WriteCheckOutcome,
};
use crate::{
    failing_work::FailingWork,
    lifecycle::Lifecycle,
    read_executor::{ActiveServiceGuardCell, DatabaseCell},
    ServiceState,
};

/// The time between the starts of two polls. A slower poll is followed at once.
const INTERVAL: Duration = Duration::from_secs(1);

/// How old a poll may be for a dropped service to still wait it out. A sound poll ends well within
/// it, so that the database is free once the service is gone; an older one is not waited for.
const DROP_GRACE: Duration = Duration::from_secs(1);

/// The service's answer at one moment.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReadinessSnapshot {
    /// Rises whenever the evaluation differs from the one before, the time left of a hold included,
    /// or the last reading says something else; the time of a reading alone does not raise it.
    pub generation: u64,
    /// The service state the evaluation was made from.
    pub lifecycle: ServiceState,
    pub evaluation: Evaluation,
    /// What the latest poll read, `None` until a poll has ended.
    pub last_reading: Option<LastReading>,
    /// The index scheduler's state and failures as last seen, `None` before it was looked at.
    pub(crate) scheduler: Option<(SchedulerState, SchedulerObservation)>,
    /// Whether that reading was current when this answer was made.
    reading_is_current: bool,
}

/// What one poll read from the store, before the checks and the age are applied to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct LastReading {
    pub health: StorageHealthState,
    /// The engine's count, `None` if it could not be read.
    pub background_errors: Option<u64>,
    /// `None` if it could not be read.
    pub memory_pressure: Option<PressureState>,
    /// When the poll began.
    pub observed_at: Instant,
}

impl ReadinessSnapshot {
    /// The memory pressure that can still be claimed: a pressure that was read, or a clear reading
    /// while it is current. `None` is unknown.
    #[must_use]
    pub fn published_pressure(&self) -> Option<PressureState> {
        match self.last_reading?.memory_pressure? {
            PressureState::Normal if !self.reading_is_current => None,
            state => Some(state),
        }
    }

    /// Whether `other` answers the same, leaving out when the reading was taken.
    fn says_the_same(&self, other: &ReadinessSnapshot) -> bool {
        let read = |snapshot: &ReadinessSnapshot| {
            snapshot
                .last_reading
                .map(|last| (last.health, last.background_errors, last.memory_pressure))
        };
        self.evaluation == other.evaluation
            && self.scheduler == other.scheduler
            && read(self) == read(other)
            && self.published_pressure() == other.published_pressure()
    }
}

/// What one poll reads from the engine.
#[derive(Clone, Copy, Debug)]
struct Polled {
    reading: Option<StorageReading>,
    background_errors: Option<u64>,
    write_check: WriteCheckOutcome,
    read_check: ReadCheckOutcome,
    memory_pressure: Option<PressureState>,
}

impl Polled {
    /// Before the first poll has ended.
    const NOTHING: Polled = Polled {
        reading: None,
        background_errors: None,
        write_check: WriteCheckOutcome::Passed,
        read_check: ReadCheckOutcome::Passed,
        memory_pressure: None,
    };
}

/// What can be read without waiting for the engine.
#[derive(Clone, Debug)]
struct Live {
    /// The failure the store has on record.
    recorded: Option<StorageError>,
    scheduler: SchedulerState,
    scheduler_ticks: SchedulerObservation,
}

enum Event {
    Polled(Polled, Duration),
    /// No further poll will come.
    ProbeEnded,
    Stop,
}

/// Says that the thread that makes the polls has ended, also when it unwinds.
struct ProbeEnds(Sender<Event>);

impl Drop for ProbeEnds {
    fn drop(&mut self) {
        // Nobody listens once the publisher has ended.
        let _ = self.0.send(Event::ProbeEnded);
    }
}

#[derive(Default)]
struct State {
    holds: Holds,
    /// The latest poll and when it began.
    polled: Option<(Polled, Duration)>,
    live: Option<Live>,
    /// When the poll now under way began.
    polling_since: Option<Instant>,
    /// Whether reads were refused for maintenance when last asked. It stays once the database is
    /// released. A hosted shutdown seals the storage, which keeps refused reads refused, so that
    /// the reason of a run it cut short is kept; a service not started hosted seals nothing.
    maintenance: bool,
    snapshot: Option<ReadinessSnapshot>,
}

/// What has been logged.
#[derive(Default)]
struct Logged {
    last: Option<LogKey>,
    #[cfg(test)]
    history: Vec<LogKey>,
}

struct Shared {
    lifecycle: Lifecycle,
    origin: Instant,
    stopped: AtomicBool,
    state: Mutex<State>,
    /// The database of the service, once watched. Its cell may be locked under `state`.
    database: OnceLock<DatabaseCell>,
    /// Held from an evaluation until its line is written, so that lines keep the order of what
    /// they say. Taken before `state`, and by no poll or snapshot.
    logged: Mutex<Logged>,
    /// How many snapshots were asked for.
    #[cfg(test)]
    snapshots: std::sync::atomic::AtomicU64,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Evaluate, and log if the answer changed in more than the time left of a hold. Unless this
    /// is the last line of a shutdown, nothing is logged once a stop was asked for.
    fn publish_change(&self, last_of_shutdown: bool) {
        let mut logged = self.logged.lock().unwrap_or_else(PoisonError::into_inner);
        if !last_of_shutdown && self.stopped.load(Ordering::SeqCst) {
            return;
        }
        let snapshot = self.evaluate();
        let key = LogKey::of(&snapshot.evaluation);
        if logged.last.as_ref() == Some(&key) {
            return;
        }
        key.log(snapshot.generation);
        #[cfg(test)]
        logged.history.push(key.clone());
        logged.last = Some(key);
    }

    fn observation(&self, state: &State, polled: &Polled) -> Observation {
        let live = state.live.as_ref();
        Observation {
            lifecycle: ServiceState::from(self.lifecycle.state()),
            storage: with_recorded(polled.reading, live.and_then(|live| live.recorded.as_ref())),
            write_check: polled.write_check,
            read_check: polled.read_check,
            maintenance: state.maintenance,
            scheduler: live.map_or(SchedulerState::Running, |live| live.scheduler),
            scheduler_ticks: live.map_or_else(Default::default, |live| live.scheduler_ticks),
            memory_pressure: polled.memory_pressure,
        }
    }

    /// The answer now, from what has been stored and the present lifecycle.
    fn evaluate(&self) -> ReadinessSnapshot {
        let mut state = self.state();
        // Asked here and not by a poll, which may be stuck behind the run. It calls no engine.
        let held = self.database.get();
        if let Some(held) = held.and_then(|db| db.peek(Database::reads_held_by_maintenance)) {
            state.maintenance = held;
        }
        let now = self.origin.elapsed();
        let last_reading = state.polled.map(|(polled, taken_at)| LastReading {
            health: polled
                .reading
                .map_or(StorageHealthState::Unknown, |reading| reading.health),
            background_errors: polled.background_errors,
            memory_pressure: polled.memory_pressure,
            observed_at: self.origin + taken_at,
        });
        let (polled, taken_at) = state.polled.unwrap_or((Polled::NOTHING, now));
        let observation = self.observation(&state, &polled);
        let limits = Limits::default();
        let (holds, evaluation) =
            assess_over_time(state.holds, &observation, taken_at, now, &limits);
        state.holds = holds;
        let mut snapshot = ReadinessSnapshot {
            generation: 1,
            lifecycle: observation.lifecycle,
            evaluation,
            last_reading,
            scheduler: state
                .live
                .as_ref()
                .map(|live| (live.scheduler, live.scheduler_ticks)),
            reading_is_current: limits.is_current(taken_at, now),
        };
        if let Some(last) = &state.snapshot {
            snapshot.generation = last.generation + u64::from(!snapshot.says_the_same(last));
        }
        state.snapshot = Some(snapshot.clone());
        snapshot
    }
}

/// `reading` with the health a recorded failure gives, which is newer than any poll and does not
/// wait for one.
fn with_recorded(
    reading: Option<StorageReading>,
    recorded: Option<&StorageError>,
) -> Option<StorageReading> {
    let Some(error) = recorded else {
        return reading;
    };
    let cause = match error {
        StorageError::WriteRefused { cause } => cause,
        other => other,
    };
    let health = match cause {
        StorageError::Corrupt(_) => StorageHealthState::Failed,
        _ => StorageHealthState::WriteUnavailable,
    };
    Some(StorageReading {
        health: reading.map_or(health, |reading| reading.health.max(health)),
        stall: reading.map_or(StallSignal::Unknown, |reading| reading.stall),
    })
}

/// Whether there is a reason to ask the engine if it can take a write.
struct Doubt {
    /// The last check did not pass.
    unresolved: bool,
    /// The background-error count read before the last check that passed.
    passed_at: Option<u64>,
}

impl Default for Doubt {
    fn default() -> Self {
        Doubt {
            unresolved: false,
            passed_at: Some(0),
        }
    }
}

impl Doubt {
    fn asks(&self, commit_failed: bool, background_errors: Option<u64>) -> bool {
        self.unresolved
            || commit_failed
            || background_errors.is_none()
            || background_errors != self.passed_at
    }

    fn answered(&mut self, background_errors: Option<u64>, passed: bool) {
        self.unresolved = !passed;
        if passed {
            self.passed_at = background_errors;
        }
    }
}

/// The engine calls of a poll.
trait PolledStore {
    fn health(&self) -> (StorageHealthState, StallSignal, Option<u64>);
    fn latest_commit_failed_io(&self) -> bool;
    fn can_accept_write(&self) -> StoreWriteCheck;
    fn can_read(&self) -> StoreReadCheck;
    fn pressure(&self) -> Option<PressureState>;
}

impl PolledStore for Database {
    fn health(&self) -> (StorageHealthState, StallSignal, Option<u64>) {
        let health = self.storage_health();
        (health.state, health.stall, health.background_errors)
    }
    fn latest_commit_failed_io(&self) -> bool {
        Database::latest_commit_failed_io(self)
    }
    fn can_accept_write(&self) -> StoreWriteCheck {
        Database::can_accept_write(self)
    }
    fn can_read(&self) -> StoreReadCheck {
        Database::can_read(self)
    }
    fn pressure(&self) -> Option<PressureState> {
        self.memory_pressure().ok().map(|pressure| pressure.state)
    }
}

fn poll(store: &impl PolledStore, doubt: &mut Doubt) -> Polled {
    let (health, stall, background_errors) = store.health();
    let write_check = if doubt.asks(store.latest_commit_failed_io(), background_errors) {
        let answer = match store.can_accept_write() {
            StoreWriteCheck::Passed => WriteCheckOutcome::Passed,
            StoreWriteCheck::Stalled => WriteCheckOutcome::Stalled,
            _ => WriteCheckOutcome::Failed,
        };
        doubt.answered(background_errors, answer == WriteCheckOutcome::Passed);
        answer
    } else {
        WriteCheckOutcome::Passed
    };
    let read_check = match store.can_read() {
        StoreReadCheck::Passed => ReadCheckOutcome::Passed,
        _ => ReadCheckOutcome::Failed,
    };
    Polled {
        reading: Some(StorageReading { health, stall }),
        background_errors,
        write_check,
        read_check,
        memory_pressure: store.pressure(),
    }
}

/// What a test runs inside each poll of the next service started on its thread.
#[cfg(test)]
type PollHook = Box<dyn FnMut() + Send>;

#[cfg(test)]
thread_local! {
    static PLANTED_HOOK: std::cell::Cell<Option<PollHook>> = const { std::cell::Cell::new(None) };
    static PLANTED_LIMIT: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) };
}

/// Run `hook` inside each poll, while it holds the database, and give the join `limit`.
#[cfg(test)]
pub(crate) fn plant_poll_hook(hook: impl FnMut() + Send + 'static, limit: Duration) {
    PLANTED_HOOK.set(Some(Box::new(hook)));
    PLANTED_LIMIT.set(Some(limit));
}

/// The polls of a service's own database. `None` once the database is released.
fn store_probe(
    database: DatabaseCell,
    guard: ActiveServiceGuardCell,
) -> impl FnMut() -> Option<Polled> + Send + 'static {
    let mut doubt = Doubt::default();
    #[cfg(test)]
    let mut hook = PLANTED_HOOK.take();
    move || {
        // Held for this poll only, and counted by the release like any reader.
        let (db, _share) = database.acquire(&guard)?;
        #[cfg(test)]
        if let Some(hook) = &mut hook {
            hook();
        }
        Some(poll(&*db, &mut doubt))
    }
}

struct Threads {
    events: Sender<Event>,
    /// Closed once both threads have ended.
    ended: Receiver<()>,
    handles: [JoinHandle<()>; 2],
}

/// The two threads of one service.
pub(crate) struct Poller {
    shared: Arc<Shared>,
    /// How long after the stop was asked for a join may wait.
    join_limit: Duration,
    stopped_at: OnceLock<Instant>,
    /// A join has waited its limit: a drop does not wait again.
    gave_up: AtomicBool,
    threads: Mutex<Option<Threads>>,
    panicked: AtomicBool,
    /// Closed once the first poll is published, or none can come.
    first: OnceLock<watch::Receiver<()>>,
}

impl Poller {
    /// A poller that has not started: it answers, but has seen nothing.
    pub(crate) fn new(lifecycle: Lifecycle, join_limit: Duration) -> Arc<Self> {
        #[cfg(test)]
        let join_limit = PLANTED_LIMIT.take().unwrap_or(join_limit);
        Arc::new(Poller {
            shared: Arc::new(Shared {
                lifecycle,
                origin: Instant::now(),
                stopped: AtomicBool::new(false),
                state: Mutex::default(),
                database: OnceLock::new(),
                logged: Mutex::default(),
                #[cfg(test)]
                snapshots: Default::default(),
            }),
            join_limit,
            stopped_at: OnceLock::new(),
            gave_up: AtomicBool::new(false),
            threads: Mutex::new(None),
            panicked: AtomicBool::new(false),
            first: OnceLock::new(),
        })
    }

    /// Start watching the database of a service.
    pub(crate) fn watch(
        &self,
        database: DatabaseCell,
        guard: ActiveServiceGuardCell,
    ) -> std::io::Result<()> {
        let live = database.clone();
        let _ = self.shared.database.set(database.clone());
        let mut failing = FailingWork::default();
        let shared = Arc::clone(&self.shared);
        self.start(store_probe(database, guard), move || {
            let (seen, failures) = live.peek(|db| {
                let seen = Live {
                    recorded: db.write_refusal(),
                    scheduler: db.scheduler_state(),
                    scheduler_ticks: db.scheduler_observation(),
                };
                (seen, db.scheduler_failures())
            })?;
            // Nothing is logged once a stop was asked for.
            if !shared.stopped.load(Ordering::SeqCst) {
                failing.note(&failures);
            }
            Some(seen)
        })
    }

    fn start(
        &self,
        mut probe: impl FnMut() -> Option<Polled> + Send + 'static,
        mut live: impl FnMut() -> Option<Live> + Send + 'static,
    ) -> std::io::Result<()> {
        let (events, received) = mpsc::channel();
        let (ask, asked) = mpsc::channel::<()>();
        let (running, ended) = mpsc::channel::<()>();

        let (shared, results, probing) =
            (Arc::clone(&self.shared), events.clone(), running.clone());
        let probe_thread = std::thread::Builder::new()
            .name("grax-readiness-probe".to_owned())
            .spawn(move || {
                let _running = probing;
                let ends = ProbeEnds(results);
                for () in asked {
                    shared.state().polling_since = Some(Instant::now());
                    if shared.stopped.load(Ordering::SeqCst) {
                        break;
                    }
                    let taken_at = shared.origin.elapsed();
                    let polled = probe();
                    shared.state().polling_since = None;
                    let Some(polled) = polled else { break };
                    if ends.0.send(Event::Polled(polled, taken_at)).is_err() {
                        break;
                    }
                }
            })?;
        let (seen, first) = watch::channel(());
        let _ = self.first.set(first);
        let shared = Arc::clone(&self.shared);
        let watch_thread = std::thread::Builder::new()
            .name("grax-readiness".to_owned())
            .spawn(move || {
                let _running = running;
                publish(&shared, &received, &ask, &mut live, seen);
            })?;

        *self.threads.lock().unwrap_or_else(PoisonError::into_inner) = Some(Threads {
            events,
            ended,
            handles: [probe_thread, watch_thread],
        });
        Ok(())
    }

    /// Ends once the first poll is part of the answer, or once none can come.
    pub(crate) fn first_observation(&self) -> impl Future<Output = ()> {
        let first = self.first.get().cloned();
        async move {
            if let Some(mut first) = first {
                // Nothing is ever sent: the wait ends when the sender is dropped.
                let _ = first.changed().await;
            }
        }
    }

    pub(crate) fn snapshot(&self) -> ReadinessSnapshot {
        #[cfg(test)]
        self.shared.snapshots.fetch_add(1, Ordering::SeqCst);
        self.shared.evaluate()
    }

    #[cfg(test)]
    pub(crate) fn snapshots_asked(&self) -> u64 {
        self.shared.snapshots.load(Ordering::SeqCst)
    }

    /// The health the last poll found, with any failure the store has on record, however long ago
    /// that poll was. `None` before the first. It calls no engine.
    pub(crate) fn last_health(&self) -> Option<StorageHealthState> {
        let state = self.shared.state();
        let (polled, _) = state.polled?;
        Some(assess(&self.shared.observation(&state, &polled)).health)
    }

    /// Ask both threads to end, without waiting for them.
    pub(crate) fn stop(&self) {
        self.stopped_at.get_or_init(Instant::now);
        self.shared.stopped.store(true, Ordering::SeqCst);
        // A join holds this lock only after a stop has been sent.
        if let Ok(threads) = self.threads.try_lock() {
            if let Some(threads) = &*threads {
                let _ = threads.events.send(Event::Stop);
            }
        }
    }

    /// Stop polling for a shutdown and log the answer as it is now, the last line of this service.
    pub(crate) fn stop_for_shutdown(&self) {
        self.stop();
        self.shared.publish_change(true);
    }

    /// Stop and wait for both threads, until the limit after the stop was first asked for. A poll
    /// that is still in the engine then is left running, with its hold on the database. False if
    /// the threads have not both ended.
    pub(crate) fn join(&self) -> bool {
        self.stop();
        let asked = *self.stopped_at.get_or_init(Instant::now);
        let ended = self.collect(self.join_limit.saturating_sub(asked.elapsed()));
        if !ended {
            self.gave_up.store(true, Ordering::SeqCst);
        }
        ended
    }

    /// Wait at most `wait` for both threads to end, and take up how they did.
    fn collect(&self, wait: Duration) -> bool {
        let mut threads = self.threads.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(running) = &*threads else {
            return true;
        };
        if running.ended.recv_timeout(wait) != Err(RecvTimeoutError::Disconnected) {
            return false;
        }
        for handle in threads.take().into_iter().flat_map(|ended| ended.handles) {
            if handle.join().is_err() {
                self.panicked.store(true, Ordering::SeqCst);
            }
        }
        true
    }

    /// Whether a join found that one of the threads had panicked.
    pub(crate) fn panicked(&self) -> bool {
        self.panicked.load(Ordering::SeqCst)
    }
}

impl Drop for Poller {
    fn drop(&mut self) {
        self.stop();
        if self.gave_up.load(Ordering::SeqCst) {
            return;
        }
        // Copied out: no lock a poll needs is held during the wait.
        let under_way = self.shared.state().polling_since;
        let age = under_way.map_or(Duration::ZERO, |since| since.elapsed());
        self.collect(DROP_GRACE.saturating_sub(age));
    }
}

/// The publishing thread: asks for a poll when one is due and none is outstanding, and on every
/// wake stores what it has, evaluates and logs a change.
fn publish(
    shared: &Shared,
    events: &Receiver<Event>,
    ask: &Sender<()>,
    live: &mut impl FnMut() -> Option<Live>,
    first: watch::Sender<()>,
) {
    let mut first = Some(first);
    let mut next = Instant::now();
    let mut outstanding = false;
    loop {
        if !outstanding && Instant::now() >= next {
            next = Instant::now() + INTERVAL;
            outstanding = ask.send(()).is_ok();
        }
        let wait = if outstanding {
            INTERVAL
        } else {
            next.saturating_duration_since(Instant::now())
        };
        let mut stop = false;
        let mut observed = false;
        match events.recv_timeout(wait) {
            Ok(Event::Polled(polled, taken_at)) => {
                outstanding = false;
                shared.state().polled = Some((polled, taken_at));
                observed = true;
            }
            Ok(Event::ProbeEnded) => observed = true,
            Ok(Event::Stop) | Err(RecvTimeoutError::Disconnected) => stop = true,
            Err(RecvTimeoutError::Timeout) => {}
        }
        if let Some(seen) = live() {
            shared.state().live = Some(seen);
        }
        shared.publish_change(false);
        if observed {
            drop(first.take());
        }
        if stop {
            return;
        }
    }
}

/// What a change of is worth a log line: everything but the time left of a hold.
#[derive(Clone, Debug, PartialEq, Eq)]
struct LogKey {
    readiness: Readiness,
    health: StorageHealthState,
    reasons: Vec<Reason>,
    held: Vec<Reason>,
}

impl LogKey {
    fn of(evaluation: &Evaluation) -> Self {
        LogKey {
            readiness: evaluation.assessment.readiness,
            health: evaluation.assessment.health,
            reasons: evaluation.assessment.reasons.clone(),
            held: evaluation.held.iter().map(|held| held.reason).collect(),
        }
    }

    /// `generation` is the one at which the publisher saw the change. It also rises without a
    /// line, so it is no part of the key.
    fn log(&self, generation: u64) {
        tracing::info!(
            generation,
            engine_identity = grax::build_identity().storage_engine.persisted_name(),
            readiness = self.readiness.as_str(),
            health = health_name(self.health),
            reasons = %reason_names(&self.reasons),
            held = %reason_names(&self.held),
            "readiness changed"
        );
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod shutdown_tests;

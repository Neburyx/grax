//! The two threads against polls that a test controls.
#![cfg(test)]

use std::future::Future;
use std::pin::pin;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
};
use std::task::{Context, Waker};
use std::time::{Duration, Instant};

use grax::{PressureState, SchedulerState, StallSignal, StorageHealthState};
use grax_storage::StorageError;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::*;

fn lifecycle() -> Lifecycle {
    Lifecycle::new()
}

fn healthy() -> Polled {
    Polled {
        reading: Some(StorageReading {
            health: StorageHealthState::Healthy,
            stall: StallSignal::Clear,
        }),
        background_errors: Some(0),
        write_check: WriteCheckOutcome::Passed,
        read_check: ReadCheckOutcome::Passed,
        memory_pressure: Some(PressureState::Normal),
    }
}

fn quiet() -> Option<Live> {
    Some(Live {
        recorded: None,
        scheduler: SchedulerState::Running,
        scheduler_ticks: Default::default(),
    })
}

fn refused(cause: StorageError) -> StorageError {
    StorageError::WriteRefused {
        cause: Box::new(cause),
    }
}

/// The first snapshot that satisfies `wanted`.
fn wait_for(poller: &Poller, wanted: impl Fn(&ReadinessSnapshot) -> bool) -> ReadinessSnapshot {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let snapshot = poller.snapshot();
        if wanted(&snapshot) {
            return snapshot;
        }
        assert!(Instant::now() < deadline, "{snapshot:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn readiness(snapshot: &ReadinessSnapshot) -> Readiness {
    snapshot.evaluation.assessment.readiness
}

fn reasons(snapshot: &ReadinessSnapshot) -> &[Reason] {
    &snapshot.evaluation.assessment.reasons
}

#[test]
fn polls_are_much_closer_together_than_the_freshness_bound() {
    assert_eq!(INTERVAL, Duration::from_secs(1));
    assert!(INTERVAL * 5 <= Limits::default().freshness);
}

#[test]
fn a_hung_poll_does_not_leave_the_last_answer_standing() {
    let polls = Arc::new(AtomicUsize::new(0));
    let (release, held) = mpsc::channel::<()>();
    let counted = Arc::clone(&polls);
    let poller = Poller::new(lifecycle(), Duration::from_secs(10));
    let started = Instant::now();
    poller
        .start(
            move || {
                if counted.fetch_add(1, Ordering::SeqCst) > 0 {
                    let _ = held.recv();
                }
                Some(healthy())
            },
            quiet,
        )
        .unwrap();

    let ready = wait_for(&poller, |s| readiness(s) == Readiness::Ready);
    let again = poller.snapshot();
    assert_eq!(
        (again.generation, &again.evaluation),
        (ready.generation, &ready.evaluation),
        "nothing changed"
    );
    let stale = wait_for(&poller, |s| readiness(s) == Readiness::NotReady);
    assert!(started.elapsed() > Limits::default().freshness);
    assert_eq!(reasons(&stale), [Reason::StorageUnknown]);
    // What was read is still shown, but an old clear pressure is no longer claimed.
    let last = stale.last_reading.expect("a poll has ended");
    assert_eq!(last.memory_pressure, Some(PressureState::Normal));
    assert_eq!(ready.published_pressure(), Some(PressureState::Normal));
    assert_eq!(stale.published_pressure(), None);
    let (health, pressure) = crate::admin::health_storage_to_wire(&stale);
    assert!(health.observed_age_ms.expect("a poll has ended") >= 5_000);
    assert_eq!(health.state, grax_wire::WireStorageHealthState::Unknown);
    assert_eq!(pressure, grax_wire::WireMemoryPressure::Unknown);
    assert!(stale.generation > ready.generation);
    assert_eq!(
        polls.load(Ordering::SeqCst),
        2,
        "no poll was started behind the hung one"
    );

    drop(release);
    std::thread::sleep(Duration::from_millis(500));
    assert!(polls.load(Ordering::SeqCst) <= 3, "no burst to catch up");
    assert!(poller.join());
    assert!(!poller.panicked());
}

#[test]
fn a_late_poll_is_as_old_as_its_start_and_still_shows_a_condition() {
    let poller = Poller::new(lifecycle(), Duration::from_secs(10));
    let mut slow = true;
    poller
        .start(
            move || {
                if !std::mem::take(&mut slow) {
                    std::thread::sleep(Duration::from_secs(60));
                }
                std::thread::sleep(Duration::from_millis(5_500));
                let mut polled = healthy();
                polled.reading = Some(StorageReading {
                    health: StorageHealthState::Stalled,
                    stall: StallSignal::Stalled,
                });
                Some(polled)
            },
            quiet,
        )
        .unwrap();

    let late = wait_for(&poller, |s| reasons(s).contains(&Reason::Stalled));
    assert_eq!(reasons(&late), [Reason::StorageUnknown, Reason::Stalled]);
}

#[test]
fn a_recorded_failure_shows_while_the_first_poll_hangs() {
    let (_release, held) = mpsc::channel::<()>();
    let poller = Poller::new(lifecycle(), Duration::ZERO);
    poller
        .start(
            move || {
                let _ = held.recv();
                None
            },
            || {
                quiet().map(|live| Live {
                    recorded: Some(refused(StorageError::Corrupt("x".to_owned()))),
                    ..live
                })
            },
        )
        .unwrap();

    let failed = wait_for(&poller, |s| reasons(s).contains(&Reason::StorageFailed));
    assert_eq!(
        failed.evaluation.assessment.health,
        StorageHealthState::Failed
    );
}

#[test]
fn a_record_gives_the_health_its_cause_means_and_never_lowers_it() {
    let health = |reading, error: StorageError| {
        with_recorded(reading, Some(&error)).map(|reading| (reading.health, reading.stall))
    };
    assert_eq!(
        health(None, refused(StorageError::WriteStopped)),
        Some((StorageHealthState::WriteUnavailable, StallSignal::Unknown))
    );
    assert_eq!(
        health(healthy().reading, refused(StorageError::NoSpace)),
        Some((StorageHealthState::WriteUnavailable, StallSignal::Clear))
    );
    assert_eq!(
        health(
            healthy().reading,
            refused(StorageError::Corrupt("x".to_owned()))
        ),
        Some((StorageHealthState::Failed, StallSignal::Clear))
    );
    let failed = Some(StorageReading {
        health: StorageHealthState::Failed,
        stall: StallSignal::Clear,
    });
    assert_eq!(
        health(failed, refused(StorageError::NoSpace)),
        Some((StorageHealthState::Failed, StallSignal::Clear))
    );
    assert_eq!(with_recorded(None, None), None);
}

#[test]
fn the_write_check_is_asked_only_on_doubt_and_until_it_passes() {
    let mut doubt = Doubt::default();
    assert!(!doubt.asks(false, Some(0)));
    assert!(doubt.asks(true, Some(0)), "the latest commit failed");
    assert!(doubt.asks(false, None), "unread is not zero");
    assert!(doubt.asks(false, Some(1)), "the count changed");

    doubt.answered(Some(1), false);
    assert!(doubt.asks(false, Some(0)), "it has not passed yet");
    doubt.answered(Some(1), true);
    assert!(!doubt.asks(false, Some(1)));
    assert!(doubt.asks(false, Some(2)));
}

#[test]
fn a_hold_counting_down_is_not_a_change_to_log() {
    use crate::readiness::{Assessment, HeldCondition, ObservedCondition};

    let evaluation = |held: Option<u64>| Evaluation {
        assessment: Assessment {
            readiness: Readiness::NotReady,
            health: StorageHealthState::Healthy,
            reasons: vec![Reason::Stalled],
        },
        held: held
            .map(|seconds| HeldCondition {
                reason: Reason::Stalled,
                observed: ObservedCondition::Absent,
                remaining: Duration::from_secs(seconds),
            })
            .into_iter()
            .collect(),
    };
    assert_eq!(
        LogKey::of(&evaluation(Some(9))),
        LogKey::of(&evaluation(Some(3)))
    );
    assert_ne!(
        LogKey::of(&evaluation(Some(9))),
        LogKey::of(&evaluation(None)),
        "active and held differ"
    );
}

#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Lines {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn each_line_names_the_generation_of_the_answer_it_tells_of() {
    let log = Lines::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let poller = Poller::new(lifecycle(), Duration::from_secs(1));
    tracing::subscriber::with_default(subscriber, || {
        for maintenance in [false, true] {
            poller.shared.state().maintenance = maintenance;
            poller.shared.publish_change(false);
            let generation = poller.snapshot().generation;
            let logged = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
            let line = logged.lines().last().unwrap();
            assert!(
                line.contains(&format!(" generation={generation} ")),
                "{line}"
            );
        }
    });
    assert_eq!(poller.snapshot().generation, 2);
    assert_eq!(
        log.0.lock().unwrap().split(|byte| *byte == b'\n').count(),
        3
    );
}

#[test]
fn a_join_gives_up_on_a_stuck_poll_which_keeps_its_hold_on_the_database() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("readiness-stuck").unwrap(),
    );
    let database = grax::Database::create(authority.path().unwrap()).unwrap();
    let guard = ActiveServiceGuardCell::new(Arc::new(database.try_claim_service(1).unwrap()));
    let cell = DatabaseCell::new(database);
    let (entered, in_poll) = mpsc::channel();
    let (release, held) = mpsc::channel::<()>();
    let poller = Poller::new(lifecycle(), Duration::from_millis(200));
    let (reading, claim) = (cell.clone(), guard);
    let (running, ended) = mpsc::channel::<()>();
    poller
        .start(
            move || {
                let _running = &running;
                let _database = reading.acquire(&claim);
                entered.send(()).unwrap();
                let _ = held.recv();
                None
            },
            quiet,
        )
        .unwrap();
    in_poll.recv().unwrap();

    let started = Instant::now();
    assert!(!poller.join());
    assert!(started.elapsed() >= Duration::from_millis(200));
    assert_eq!(cell.reader_shares(), 1);

    let again = Instant::now();
    poller.join();
    assert!(
        again.elapsed() < Duration::from_millis(200),
        "the limit counts from the first stop"
    );
    // A poll that reads as just begun: a drop that waited again would take the whole grace.
    poller.shared.state().polling_since = Some(Instant::now() + Duration::from_secs(60));
    let dropped = Instant::now();
    drop(poller);
    assert!(
        dropped.elapsed() < DROP_GRACE,
        "a join that gave up is not repeated"
    );
    // With the cell emptied the poll holds the last handle, so the database has closed by the time
    // its thread ends, and not while the test process exits.
    cell.release();
    release.send(()).unwrap();
    assert_eq!(
        ended.recv_timeout(Duration::from_secs(10)),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
}

#[test]
fn a_drop_waits_out_a_sound_poll_and_not_an_old_one() {
    for (length, waited) in [(200, true), (30_000, false)] {
        let held = Arc::new(());
        let inside = Arc::clone(&held);
        let (entered, in_poll) = mpsc::channel();
        let poller = Poller::new(lifecycle(), Duration::from_secs(60));
        poller
            .start(
                move || {
                    let _share = &inside;
                    entered.send(()).unwrap();
                    std::thread::sleep(Duration::from_millis(length));
                    None
                },
                quiet,
            )
            .unwrap();
        in_poll.recv().unwrap();
        if !waited {
            std::thread::sleep(DROP_GRACE);
        }

        let started = Instant::now();
        drop(poller);
        if waited {
            assert_eq!(Arc::strong_count(&held), 1, "the poll has let go");
        } else {
            assert!(started.elapsed() < DROP_GRACE);
        }
    }
}

#[test]
fn a_drop_with_no_poll_under_way_returns_at_once() {
    let poller = Poller::new(lifecycle(), Duration::from_secs(10));
    poller.start(|| Some(healthy()), quiet).unwrap();
    wait_for(&poller, |s| readiness(s) == Readiness::Ready);
    std::thread::sleep(Duration::from_millis(100));

    let started = Instant::now();
    drop(poller);
    assert!(started.elapsed() < DROP_GRACE);
}

#[test]
fn a_drop_stops_waiting_a_second_after_the_poll_began() {
    let (entered, in_poll) = mpsc::channel();
    let (_release, held) = mpsc::channel::<()>();
    let poller = Poller::new(lifecycle(), Duration::from_secs(60));
    poller
        .start(
            move || {
                entered.send(()).unwrap();
                let _ = held.recv();
                None
            },
            quiet,
        )
        .unwrap();
    in_poll.recv().unwrap();
    // The poll reads as begun a while ago: a drop waits for what is left of the grace.
    let began = Instant::now() - Duration::from_millis(700);
    poller.shared.state().polling_since = Some(began);

    let dropped = Instant::now();
    drop(poller);
    let waited = dropped.elapsed();
    assert!(began.elapsed() >= DROP_GRACE, "{waited:?}");
    assert!(waited < DROP_GRACE, "{waited:?}");
}

/// A store that answers what a test sets.
#[derive(Default)]
struct Answers {
    commit_failed: AtomicBool,
    write_refused: AtomicBool,
    write_stalled: AtomicBool,
    pressure_unread: AtomicBool,
    pressured: AtomicBool,
    errors: AtomicUsize,
    errors_unread: AtomicBool,
}

impl PolledStore for Arc<Answers> {
    fn health(&self) -> (StorageHealthState, StallSignal, Option<u64>) {
        let errors = (!self.errors_unread.load(Ordering::SeqCst))
            .then(|| self.errors.load(Ordering::SeqCst) as u64);
        (StorageHealthState::Healthy, StallSignal::Clear, errors)
    }
    fn latest_commit_failed_io(&self) -> bool {
        self.commit_failed.load(Ordering::SeqCst)
    }
    fn can_accept_write(&self) -> StoreWriteCheck {
        if self.write_refused.load(Ordering::SeqCst) {
            StoreWriteCheck::Refused(StorageError::NoSpace)
        } else if self.write_stalled.load(Ordering::SeqCst) {
            StoreWriteCheck::Stalled
        } else {
            StoreWriteCheck::Passed
        }
    }
    fn can_read(&self) -> StoreReadCheck {
        StoreReadCheck::Passed
    }
    fn pressure(&self) -> Option<PressureState> {
        let state = if self.pressured.load(Ordering::SeqCst) {
            PressureState::Pressure
        } else {
            PressureState::Normal
        };
        (!self.pressure_unread.load(Ordering::SeqCst)).then_some(state)
    }
}

fn polling(answers: &Arc<Answers>) -> Arc<Poller> {
    let store = Arc::clone(answers);
    let mut doubt = Doubt::default();
    let poller = Poller::new(lifecycle(), Duration::from_secs(10));
    poller
        .start(move || Some(poll(&store, &mut doubt)), quiet)
        .unwrap();
    poller
}

/// The next snapshot of a poll that began after `after`'s.
fn polled_after(poller: &Poller, after: &ReadinessSnapshot) -> ReadinessSnapshot {
    let taken = |snapshot: &ReadinessSnapshot| snapshot.last_reading.map(|last| last.observed_at);
    wait_for(poller, |s| taken(s) > taken(after))
}

#[test]
fn the_generation_follows_what_was_read_and_not_when() {
    let answers = Arc::new(Answers::default());
    let poller = polling(&answers);
    let first = wait_for(&poller, |s| readiness(s) == Readiness::Ready);
    let next = polled_after(&poller, &first);
    assert_eq!(next.generation, first.generation);

    // A count changes no verdict, and still makes a new answer.
    answers.errors.store(3, Ordering::SeqCst);
    let counted = wait_for(&poller, |s| {
        s.last_reading.and_then(|last| last.background_errors) == Some(3)
    });
    assert_eq!(counted.evaluation, first.evaluation);
    assert!(counted.generation > first.generation);

    answers.errors_unread.store(true, Ordering::SeqCst);
    let unread = wait_for(&poller, |s| {
        s.last_reading.expect("polled").background_errors.is_none()
    });
    let (health, _) = crate::admin::health_storage_to_wire(&unread);
    assert!(health.observed_state.is_some() && health.observed_age_ms.is_some());
    assert_eq!(health.background_errors, None, "never a zero for unread");

    // A high pressure and an unread one give the same verdict.
    answers.pressured.store(true, Ordering::SeqCst);
    let pressured = wait_for(&poller, |s| {
        s.published_pressure() == Some(PressureState::Pressure)
    });
    answers.pressure_unread.store(true, Ordering::SeqCst);
    let unknown = wait_for(&poller, |s| s.published_pressure().is_none());
    assert_eq!(unknown.evaluation, pressured.evaluation);
    assert!(unknown.generation > pressured.generation);
    assert_eq!(
        crate::admin::health_storage_to_wire(&unknown).1,
        grax_wire::WireMemoryPressure::Unknown
    );

    // A refused write check raises the state above what the store itself reports.
    answers.commit_failed.store(true, Ordering::SeqCst);
    answers.write_refused.store(true, Ordering::SeqCst);
    let refused = wait_for(&poller, |s| reasons(s).contains(&Reason::WriteCheckFailing));
    let (health, _) = crate::admin::health_storage_to_wire(&refused);
    assert_eq!(
        (health.state, health.observed_state),
        (
            grax_wire::WireStorageHealthState::WriteUnavailable,
            Some(grax_wire::WireStorageHealthState::Healthy)
        )
    );
}

#[test]
fn a_failed_commit_and_a_refused_write_check_show_until_a_check_passes() {
    let answers = Arc::new(Answers::default());
    answers.commit_failed.store(true, Ordering::SeqCst);
    answers.write_refused.store(true, Ordering::SeqCst);
    let poller = polling(&answers);
    let failing = wait_for(&poller, |s| reasons(s).contains(&Reason::WriteCheckFailing));
    assert_eq!(readiness(&failing), Readiness::NotReady);

    // The commit is no longer the latest, but the check has not passed yet.
    answers.commit_failed.store(false, Ordering::SeqCst);
    answers.write_refused.store(false, Ordering::SeqCst);
    wait_for(&poller, |s| readiness(s) == Readiness::Ready);
}

#[test]
fn memory_pressure_that_cannot_be_read_is_not_ready() {
    let answers = Arc::new(Answers::default());
    answers.pressure_unread.store(true, Ordering::SeqCst);
    let poller = polling(&answers);
    wait_for(&poller, |s| reasons(s) == [Reason::MemoryPressure]);
}

#[test]
fn a_stall_holds_between_polls_and_ends_after_the_hold_time() {
    let answers = Arc::new(Answers::default());
    answers.commit_failed.store(true, Ordering::SeqCst);
    answers.write_stalled.store(true, Ordering::SeqCst);
    let poller = polling(&answers);
    wait_for(&poller, |s| reasons(s) == [Reason::Stalled]);

    answers.commit_failed.store(false, Ordering::SeqCst);
    answers.write_stalled.store(false, Ordering::SeqCst);
    let cleared = Instant::now();
    let held = wait_for(&poller, |s| !s.evaluation.held.is_empty());
    assert_eq!(readiness(&held), Readiness::NotReady);
    assert!(held.evaluation.held[0].remaining > Duration::ZERO);

    wait_for(&poller, |s| readiness(s) == Readiness::Ready);
    let hold = Limits::default().hold;
    assert!(cleared.elapsed() >= hold - INTERVAL);
    assert!(cleared.elapsed() < hold + Limits::default().freshness);
}

#[test]
fn a_thread_that_panicked_is_reported_by_the_join() {
    let (entered, in_poll) = mpsc::channel();
    let poller = Poller::new(lifecycle(), Duration::from_secs(10));
    poller
        .start(
            move || {
                entered.send(()).unwrap();
                panic!("a planted poll failure")
            },
            quiet,
        )
        .unwrap();
    in_poll.recv().unwrap();

    poller.join();
    assert!(poller.panicked());
}

/// Polled by hand: a unit test builds no runtime.
fn ends_within(future: impl Future<Output = ()>, limit: Duration) -> bool {
    let mut future = pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    let deadline = Instant::now() + limit;
    while future.as_mut().poll(&mut context).is_pending() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    true
}

#[test]
fn the_first_observation_ends_once_a_poll_is_part_of_the_answer() {
    let (release, held) = mpsc::channel::<()>();
    let poller = Poller::new(lifecycle(), Duration::from_secs(10));
    poller
        .start(
            move || {
                let _ = held.recv_timeout(Duration::from_secs(30));
                Some(healthy())
            },
            quiet,
        )
        .unwrap();

    let early = poller.first_observation();
    assert!(!ends_within(early, Duration::from_millis(1_500)));
    drop(release);
    assert!(ends_within(
        poller.first_observation(),
        Duration::from_secs(20)
    ));
    assert_eq!(readiness(&poller.snapshot()), Readiness::Ready);
    assert!(poller.join());
}

#[test]
fn the_first_observation_ends_when_no_poll_can_come() {
    let poller = Poller::new(lifecycle(), Duration::from_secs(10));
    poller.start(|| panic!("injected"), quiet).unwrap();

    assert!(ends_within(
        poller.first_observation(),
        Duration::from_secs(20)
    ));
    assert_eq!(reasons(&poller.snapshot())[0], Reason::StorageUnknown);
    assert!(poller.join());
    assert!(poller.panicked());
}

#[test]
fn the_first_observation_ends_only_once_the_live_values_are_stored_too() {
    let polled = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&polled);
    let poller = Poller::new(lifecycle(), Duration::from_secs(10));
    poller
        .start(
            move || {
                done.store(true, Ordering::SeqCst);
                Some(healthy())
            },
            move || {
                if !polled.load(Ordering::SeqCst) {
                    return None;
                }
                // Slow to arrive: a wait that ended before it would not see it.
                std::thread::sleep(Duration::from_millis(500));
                quiet().map(|live| Live {
                    scheduler: SchedulerState::Panicked,
                    ..live
                })
            },
        )
        .unwrap();

    assert!(ends_within(
        poller.first_observation(),
        Duration::from_secs(20)
    ));
    assert_eq!(reasons(&poller.snapshot()), [Reason::SchedulerStopped]);
    assert!(poller.join());
}

/// Owned by a probe: says when the probe has been let go, after taking its time over it.
struct LetGo(Arc<AtomicBool>);

impl Drop for LetGo {
    fn drop(&mut self) {
        // Widens the window a start that did not wait for its probe thread would return in.
        std::thread::sleep(Duration::from_millis(200));
        self.0.store(true, Ordering::SeqCst);
    }
}

#[test]
fn a_start_that_cannot_spawn_a_thread_fails_and_leaves_no_probe() {
    for thread in [Spawned::Probe, Spawned::Publisher] {
        let poller = Poller::new(lifecycle(), Duration::from_secs(1));
        let gone = Arc::new(AtomicBool::new(false));
        let owned = LetGo(Arc::clone(&gone));
        plant_spawn_failure(thread);

        let started = poller.start(
            move || {
                let _owned = &owned;
                Some(healthy())
            },
            quiet,
        );

        assert!(started.is_err(), "{thread:?}");
        assert!(gone.load(Ordering::SeqCst), "{thread:?}: the probe is held");
    }
}

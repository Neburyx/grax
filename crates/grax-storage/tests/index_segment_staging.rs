//! A segment's staged list (the cleanup keys, the backfill node ids) is reserved from the governor
//! before it is allocated and released on every exit; a scheduler-sized segment takes the prefix the
//! governor can hold, and a segment that cannot stage even one item is refused typed, unchanged.
#![cfg(unix)]

mod segment_support;

use grax_core::{CancellationToken, MemoryOwner, Reservation, Value};
use grax_storage::{
    Database, IndexScheduler, JobStatus, SchedulerState, SegmentOutcome, StorageError, WriteLimits,
};
use segment_support::*;
use std::time::Duration;
use SegmentOutcome::{Completed, Progressed};

/// Both lists: the kind and the name the observer reports.
const LISTS: [(Kind, &str); 2] = [(Kind::Backfill, "nodes"), (Kind::Cleanup, "keys")];

fn store(tag: &str, kind: Kind) -> Fixture {
    fixture(tag, WriteLimits::default(), big_strings(6), kind)
}

fn sized(fx: &Fixture) -> Result<SegmentOutcome, StorageError> {
    let token = CancellationToken::new();
    fx.db()
        .run_sized_index_job_segment_for_test(fx.job, 512, &token)
}

/// What staging `items` entries must reserve, from the store itself: a node id is eight bytes; a
/// cleanup key is its persisted length plus its slot in the outer list.
fn expected(fx: &Fixture, kind: Kind, items: usize) -> usize {
    match kind {
        Kind::Backfill => items * size_of::<u64>(),
        Kind::Cleanup => family(&fx.rows(), "prop_index")[..items]
            .iter()
            .map(|(key, _)| key.len() + size_of::<Vec<u8>>())
            .sum(),
    }
}

/// The rows an explicit segment of `size` leaves on an unconstrained store.
fn reference(kind: Kind, tag: &str, size: u64) -> StoreRows {
    let fx = store(tag, kind);
    fx.db().run_index_job_segment(fx.job, size).unwrap();
    fx.rows()
}

/// Occupies all but `free` bytes of the governor.
fn squeeze(fx: &Fixture, free: usize) -> Reservation {
    let gov = fx.db().governor();
    let held = gov.try_reserve(MemoryOwner::Query, gov.cap() - gov.in_use() - free);
    held.unwrap()
}

fn in_use(fx: &Fixture) -> usize {
    fx.db().governor().in_use()
}

fn arm(fail_scan: Option<usize>) {
    Database::arm_staging_log_for_test(64, fail_scan);
}

fn observed() -> Vec<(&'static str, usize)> {
    Database::take_staging_log_for_test().expect("the log kept every record")
}

/// A refusal left the rows, commit sequence, log and governor as they were, and the write lane
/// takes a new transaction.
fn assert_untouched(fx: &Fixture, before: &(StoreRows, u64, usize), what: &str) {
    assert_eq!(fx.rows(), before.0, "{what}: rows");
    assert_eq!(
        fx.db().commit_seq().unwrap(),
        before.1,
        "{what}: commit sequence"
    );
    assert_eq!(in_use(fx), before.2, "{what}: governor");
    let log = fx.db().take_segment_log_for_test();
    assert_eq!(log, Some(vec![]), "{what}: no segment committed");
    drop(fx.db().begin_write().unwrap());
}

fn snapshot(fx: &Fixture) -> (StoreRows, u64, usize) {
    (fx.rows(), fx.db().commit_seq().unwrap(), in_use(fx))
}

#[test]
fn a_sized_segment_takes_the_prefix_the_governor_can_hold() {
    for (kind, list) in LISTS {
        let rows = [reference(kind, "st-ref2", 2), reference(kind, "st-ref3", 3)];
        let probe = store("st-probe", kind);
        let (two, three) = (expected(&probe, kind, 2), expected(&probe, kind, 3));
        for (free, items, tag) in [(three, 3, "at"), (three - 1, 2, "below")] {
            let fx = store(&format!("st-{tag}"), kind);
            let _squeeze = squeeze(&fx, free);
            let start = in_use(&fx);
            arm(None);
            let commits = fx.db().commit_seq().unwrap();
            assert_eq!(sized(&fx).unwrap(), Progressed, "{list} {tag}");
            // The reservation is observed during growth, at the independently computed figure.
            let held = if items == 3 { three } else { two };
            assert_eq!(observed(), [(list, held)], "{list} {tag}");
            assert_eq!(in_use(&fx), start, "{list} {tag}: released");
            assert_eq!(fx.db().commit_seq().unwrap() - commits, 1);
            assert_same_work(&fx, &rows[items - 2], &format!("{list} {tag}"));
        }
    }
}

#[test]
fn a_segment_that_cannot_stage_one_item_is_refused_unchanged_and_the_lane_is_usable() {
    for (kind, list) in LISTS {
        let probe = store("st-probe", kind);
        let (one, three) = (expected(&probe, kind, 1), expected(&probe, kind, 3));
        let rows1 = reference(kind, "st-ref1", 1);

        let fx = store("st-none", kind);
        let squeezed = squeeze(&fx, one - 1);
        let before = snapshot(&fx);
        arm(None);
        let Err(StorageError::Resource(limit)) = sized(&fx) else {
            panic!("{list}: expected a staging refusal");
        };
        assert_eq!(limit.owner, MemoryOwner::JobStaging);
        assert!(observed().is_empty());
        assert_untouched(&fx, &before, list);
        // The lane serves the next segment once the bytes are back.
        drop(squeezed);
        sized(&fx).unwrap();

        // An explicit size is not clamped: refused at the reservation one byte short, unchanged.
        let short = store("st-explicit-below", kind);
        let _squeeze = squeeze(&short, three - 1);
        let before = snapshot(&short);
        arm(None);
        let result = short.db().run_index_job_segment(short.job, 3);
        let Err(StorageError::Resource(limit)) = result else {
            panic!("{list}: expected a staging refusal, got {result:?}");
        };
        assert_eq!(
            (limit.owner, limit.requested),
            (MemoryOwner::JobStaging, three)
        );
        assert!(observed().is_empty());
        assert_untouched(&short, &before, list);

        // At exactly the figure it commits and releases.
        let exact = store("st-explicit-at", kind);
        let _squeeze = squeeze(&exact, three);
        let start = in_use(&exact);
        arm(None);
        exact.db().run_index_job_segment(exact.job, 3).unwrap();
        assert_eq!(observed(), [(list, three)]);
        assert_eq!(in_use(&exact), start);

        // Exactly one item's worth stages and commits one entry.
        let single = store("st-one", kind);
        let _squeeze = squeeze(&single, one);
        assert_eq!(sized(&single).unwrap(), Progressed);
        assert_same_work(&single, &rows1, list);
    }
}

#[test]
fn the_reservation_is_released_after_a_typed_error_and_after_an_error_in_the_second_traversal() {
    for (kind, list) in LISTS {
        // A write limit the three entries exceed: typed refusal after the reservation.
        let fx = fixture("st-typed", limits(1, DEFAULT_BYTES), big_strings(6), kind);
        let three = expected(&fx, kind, 3);
        let before = snapshot(&fx);
        arm(None);
        let result = fx.db().run_index_job_segment(fx.job, 3);
        assert!(
            matches!(result, Err(StorageError::WriteTooLarge { .. })),
            "{result:?}"
        );
        assert_eq!(observed(), [(list, three)]);
        assert_untouched(&fx, &before, list);

        // The collecting traversal fails after the reservation exists.
        let fx = store("st-second", kind);
        let before = snapshot(&fx);
        arm(Some(2));
        let result = fx.db().run_index_job_segment(fx.job, 3);
        assert!(
            matches!(result, Err(StorageError::Corrupt(_))),
            "{result:?}"
        );
        assert_eq!(observed(), [(list, three)]);
        assert_untouched(&fx, &before, list);
        arm(None);
        assert_eq!(
            fx.db().run_index_job_segment(fx.job, 3).unwrap(),
            Progressed
        );
    }
}

/// How long a cancelled worker may take to stop before the test calls it a failure.
const STOP: Duration = Duration::from_secs(10);

#[test]
fn a_cancelled_queued_wait_reserves_nothing() {
    for (kind, list) in LISTS {
        let fx = store("st-cancel", kind);
        let before = snapshot(&fx);
        let token = CancellationToken::new();
        let (db, job, cancel) = (fx.db().clone(), fx.job, token.clone());
        let held = fx.db().begin_write().unwrap();
        let queued =
            std::thread::spawn(move || db.run_sized_index_job_segment_for_test(job, 512, &cancel));
        // Rebound after the worker so the lane is released first on every exit path, as the
        // scheduler's own shutdown test does.
        let held = held;
        assert!(
            wait_until_within(STOP, || fx.db().write_waiter_count() == 1),
            "{list}"
        );
        token.cancel();
        // The worker stops with the foreground writer still holding the lane.
        assert!(
            wait_until_within(STOP, || queued.is_finished()),
            "{list}: not cancelled"
        );
        assert!(matches!(
            queued.join().unwrap(),
            Err(StorageError::Cancelled)
        ));
        assert_eq!(fx.db().write_waiter_count(), 0, "{list}");
        drop(held);
        assert_untouched(&fx, &before, list);
    }
}

#[test]
fn a_scheduler_shut_down_while_its_segment_queues_reserves_nothing() {
    for (kind, list) in LISTS {
        let fx = store("st-shutdown", kind);
        let before = snapshot(&fx);
        let status = fx.status();
        let held = fx.db().begin_write().unwrap();
        let scheduler = IndexScheduler::spawn_with_config(fx.db().clone(), config(512)).unwrap();
        // Rebound after the scheduler so the lane is released first on every exit path, as the
        // scheduler's own shutdown test does; otherwise its join could wait on a lane never freed.
        let held = held;
        assert!(
            wait_until_within(STOP, || fx.db().write_waiter_count() == 1),
            "{list}"
        );
        scheduler.begin_shutdown();
        assert!(
            wait_until_within(STOP, || scheduler.state() == SchedulerState::Stopped),
            "{list}: the queued acquisition was not cancelled"
        );
        scheduler.join().unwrap();
        assert_eq!(fx.db().write_waiter_count(), 0);
        // Joining released the scheduler's own reservation and nothing was staged beside it.
        assert_eq!(fx.db().governor().in_use_by(MemoryOwner::JobStaging), 0);
        drop(held);
        assert_eq!(fx.status(), status, "{list}: no segment ran");
        assert_untouched(&fx, &before, list);
    }
}

#[test]
fn a_failing_build_and_its_closing_writes_finish_one_staged_node_at_a_time() {
    let values = || vec![None, None, Some(Value::Map(Default::default()))];
    let done = fixture(
        "st-fail-ref",
        WriteLimits::default(),
        values(),
        Kind::Backfill,
    );
    finish(done.db(), done.job);
    let fx = fixture("st-fail", WriteLimits::default(), values(), Kind::Backfill);
    let _squeeze = squeeze(&fx, 8);
    let start = in_use(&fx);
    arm(None);
    let outcomes: Vec<_> = (0..3).map(|_| sized(&fx).unwrap()).collect();
    assert_eq!(outcomes, [Progressed, Progressed, Completed]);
    assert_eq!(fx.status(), Some(JobStatus::Failed));
    assert_eq!(observed(), [("nodes", 8); 3]);
    assert_eq!(in_use(&fx), start);
    assert_same_work(&fx, &done.rows(), "one node at a time");
}

#[test]
fn a_governor_holding_two_items_still_finishes_every_job_and_a_failure_beside_a_long_error() {
    for (kind, list) in LISTS {
        let probe = store("st-probe", kind);
        let two = expected(&probe, kind, 2);
        let all = reference(kind, "st-all", 100);
        let fx = store("st-loop", kind);
        let _squeeze = squeeze(&fx, two);
        let start = in_use(&fx);
        let mut steps = 0;
        while sized(&fx).unwrap() == Progressed {
            steps += 1;
            assert!(steps < 6, "{list}");
        }
        assert_eq!(in_use(&fx), start);
        assert_same_work(&fx, &all, list);
    }

    // A long retained job error makes every progress commit larger; the failing node is still
    // reached one staged node at a time under exact write limits and a one-node governor.
    let values = || vec![None, None, Some(Value::Map(Default::default()))];
    let long = || Some("e".repeat(1000));
    let done = fixture_with_job_error(
        "st-long-ref",
        WriteLimits::default(),
        values(),
        Kind::Backfill,
        long(),
    );
    done.db().run_index_job_segment(done.job, 3).unwrap();
    let (mutations, bytes) = done.db().take_segment_log_for_test().unwrap()[0];
    let fx = fixture_with_job_error(
        "st-long",
        limits(mutations, bytes),
        values(),
        Kind::Backfill,
        long(),
    );
    let _squeeze = squeeze(&fx, 8);
    let start = in_use(&fx);
    arm(None);
    assert_eq!(sized(&fx).unwrap(), Completed);
    assert_eq!(fx.status(), Some(JobStatus::Failed));
    assert_eq!(observed(), [("nodes", 8); 3]);
    assert_eq!(in_use(&fx), start);
    assert_same_work(&fx, &done.rows(), "long error");
}

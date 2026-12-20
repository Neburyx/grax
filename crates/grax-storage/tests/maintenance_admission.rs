use std::time::{Duration, Instant};

use grax_core::MemoryOwner;
use grax_storage::{
    Database, MaintenanceBusy, MaintenanceCause, MaintenanceError, MaintenanceLimits, Observed,
    StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// Far above any wait these tests should take, far below the 30 s default.
const PROMPT: Duration = Duration::from_secs(10);

fn create(tag: &str, limits: WriteLimits) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap()
}

fn within(bound: Duration) -> MaintenanceLimits {
    MaintenanceLimits {
        drain_timeout: bound,
        ..MaintenanceLimits::default()
    }
}

fn refusal<T: std::fmt::Debug>(result: Result<T, MaintenanceError>) -> MaintenanceBusy {
    match result {
        Err(MaintenanceError::Busy(busy)) => busy,
        other => panic!("expected a maintenance refusal, got {other:?}"),
    }
}

fn age(observed: Observed) -> Duration {
    match observed {
        Observed::Present(age) => age,
        other => panic!("expected an age, got {other:?}"),
    }
}

/// The reason a caller of `maintain` sees for a refusal.
fn reason(busy: MaintenanceBusy) -> String {
    match StorageError::from(MaintenanceError::Busy(busy)) {
        StorageError::Busy { reason } => reason,
        other => panic!("expected Busy, got {other:?}"),
    }
}

fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let watchdog = Instant::now() + PROMPT;
    while !condition() {
        assert!(Instant::now() < watchdog, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn charged(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::WriteWaiter)
}

fn nothing_queued_or_charged(db: &Database) {
    assert_eq!(db.write_gate_waiters().foreground, 0);
    assert_eq!(charged(db), 0);
}

#[test]
fn a_writer_that_outlives_the_bound_refuses_the_run_after_the_wait() {
    assert_eq!(
        MaintenanceLimits::default().drain_timeout,
        Duration::from_secs(30)
    );
    let mut owned = create("admission-bound", WriteLimits::default());
    let db = owned.handle_mut();
    let writer = db.begin_write().unwrap();
    let snapshot = db.snapshot_read().unwrap();
    let bound = Duration::from_millis(150);
    let started = Instant::now();
    let busy = refusal(db.maintain_with(within(bound)));
    let waited = started.elapsed();
    assert!(waited >= bound && waited < PROMPT);
    assert_eq!(busy.cause, MaintenanceCause::WriterOutlivedBound);
    assert!(age(busy.writer_age) >= bound);
    assert!(age(busy.oldest_read_age) > Duration::ZERO);
    assert_eq!(
        reason(busy),
        format!(
            "maintenance refused: the write lane was not acquired within the bound \
             (writer age: {:?}, oldest read age: {:?})",
            age(busy.writer_age),
            age(busy.oldest_read_age)
        )
    );
    nothing_queued_or_charged(db);
    drop(db.snapshot_read().unwrap());
    drop(snapshot);
    drop(writer);
    db.maintain_with(within(bound)).unwrap();
    nothing_queued_or_charged(db);
    drop(db.snapshot_read().unwrap());
    owned.close().unwrap();
}

#[test]
fn a_writer_that_ends_within_the_bound_lets_maintain_proceed() {
    let mut owned = create("admission-within", WriteLimits::default());
    let db = owned.handle_mut();
    let writer = db.begin_write().unwrap();
    let maintainer = {
        let db = db.clone();
        std::thread::spawn(move || db.maintain())
    };
    wait_until("the maintainer never queued", || {
        db.write_gate_waiters().foreground == 1
    });
    let second = refusal(db.maintain_with(within(Duration::ZERO)));
    assert_eq!(second.cause, MaintenanceCause::AlreadyRunning);
    assert_eq!(second.writer_age, Observed::NotExamined);
    assert_eq!(second.oldest_read_age, Observed::Absent);
    drop(db.snapshot_read().unwrap());
    drop(writer);
    maintainer.join().unwrap().unwrap();
    nothing_queued_or_charged(db);
    drop(db.snapshot_read().unwrap());
    owned.close().unwrap();
}

#[test]
fn a_zero_bound_takes_a_free_lane_and_never_waits_or_queues() {
    let mut owned = create("admission-zero", WriteLimits::default());
    let db = owned.handle_mut();
    db.maintain_with(within(Duration::ZERO)).unwrap();
    let writer = db.begin_write().unwrap();
    let snapshot = db.snapshot_read().unwrap();
    let started = Instant::now();
    let busy = refusal(db.maintain_with(within(Duration::ZERO)));
    assert!(started.elapsed() < PROMPT);
    assert_eq!(busy.cause, MaintenanceCause::WriterOutlivedBound);
    assert!(age(busy.writer_age) > Duration::ZERO);
    assert!(age(busy.oldest_read_age) > Duration::ZERO);
    nothing_queued_or_charged(db);
    drop(db.snapshot_read().unwrap());
    drop(snapshot);
    drop(writer);
    db.maintain_with(within(Duration::ZERO)).unwrap();
    nothing_queued_or_charged(db);
    owned.close().unwrap();
}

#[test]
fn a_full_write_queue_refuses_the_run_at_once_and_spares_the_queued_writer() {
    let limits = WriteLimits {
        max_write_waiters: 1,
        ..WriteLimits::default()
    };
    let mut owned = create("admission-full-queue", limits);
    let db = owned.handle_mut();
    let writer = db.begin_write().unwrap();
    let queued = {
        let db = db.clone();
        std::thread::spawn(move || drop(db.begin_write().unwrap()))
    };
    wait_until("the writer never queued", || {
        db.write_gate_waiters().foreground == 1 && charged(db) > 0
    });
    let charge = charged(db);

    let started = Instant::now();
    let busy = refusal(db.maintain_with(MaintenanceLimits::default()));
    assert!(started.elapsed() < PROMPT);
    assert_eq!(busy.cause, MaintenanceCause::WriteQueueFull);
    assert!(age(busy.writer_age) > Duration::ZERO);
    assert_eq!(busy.oldest_read_age, Observed::Absent);
    assert_eq!(
        reason(busy),
        format!(
            "maintenance refused: the write queue is full (writer age: {:?}, oldest read age: none)",
            age(busy.writer_age)
        )
    );
    assert_eq!(db.write_gate_waiters().foreground, 1);
    assert_eq!(charged(db), charge);
    drop(db.snapshot_read().unwrap());

    let busy = refusal(db.maintain_with(within(Duration::ZERO)));
    assert_eq!(busy.cause, MaintenanceCause::WriterOutlivedBound);
    assert!(age(busy.writer_age) > Duration::ZERO);
    assert_eq!(busy.oldest_read_age, Observed::Absent);
    assert_eq!(db.write_gate_waiters().foreground, 1);
    assert_eq!(charged(db), charge);
    drop(db.snapshot_read().unwrap());

    drop(writer);
    queued.join().unwrap();
    db.maintain_with(within(Duration::ZERO)).unwrap();
    nothing_queued_or_charged(db);
    owned.close().unwrap();
}

#[test]
fn an_open_read_refuses_a_zero_bound_run_at_once_with_its_age_and_leaves_the_lane_free() {
    let mut owned = create("admission-read", WriteLimits::default());
    let db = owned.handle_mut();
    let snapshot = db.snapshot_read().unwrap();
    let started = Instant::now();
    let busy = refusal(db.maintain_with(within(Duration::ZERO)));
    assert!(started.elapsed() < PROMPT);
    assert_eq!(busy.cause, MaintenanceCause::ReadsOpen);
    assert_eq!(busy.writer_age, Observed::Absent);
    assert!(age(busy.oldest_read_age) > Duration::ZERO);
    assert_eq!(
        reason(busy),
        format!(
            "maintenance refused: reads are open (writer age: none, oldest read age: {:?})",
            age(busy.oldest_read_age)
        )
    );
    drop(db.snapshot_read().unwrap());
    drop(snapshot);
    db.maintain_with(within(Duration::from_millis(100)))
        .unwrap();
    nothing_queued_or_charged(db);
    owned.close().unwrap();
}

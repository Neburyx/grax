//! Injected commit failures: a store whose commits can be armed to fail and whose post-commit
//! effects are recorded, and the observations every failed-commit leg makes.

use super::{
    assert_inventory, diff,
    sets::{apply, Set},
    Rows,
};
use grax_core::{CancellationToken, Deadline};
use grax_storage::{Catalog, CommitEffects, Database, EffectsSink, FaultPlan, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

pub const INTERMITTENT_MARKER: &str = "simulated transient I/O failure (neutral fault plan)";

/// The commit sequences of the effects delivered to the sink.
#[derive(Clone, Default)]
pub struct Recorder(Arc<Mutex<Vec<u64>>>);

impl Recorder {
    pub fn delivered(&self) -> Vec<u64> {
        self.0.lock().unwrap().clone()
    }
}

struct RecordingSink(Recorder);

impl EffectsSink for RecordingSink {
    fn consume(&self, effects: CommitEffects) {
        (self.0).0.lock().unwrap().push(effects.commit_seq);
    }
}

pub enum Arm {
    /// One failure carrying this exact text.
    OneShot(String),
    /// Every commit fails with [`INTERMITTENT_MARKER`].
    Intermittent,
}

/// A store after its setup, with everything a leg compares against taken after that setup.
pub struct Leg {
    pub authority: TemporaryCleanupAuthority,
    pub owned: OwnedTemporaryDatabase<Database>,
    pub plan: FaultPlan,
    pub recorder: Recorder,
    pub baseline: Rows,
    pub delivered: usize,
    pub wakes: u64,
}

pub fn start(set: &Set, label: &str) -> Leg {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(label).unwrap());
    let plan = FaultPlan::new();
    let recorder = Recorder::default();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_and_sink_for_test(
            path,
            plan.clone(),
            Box::new(RecordingSink(recorder.clone())),
        )
    })
    .unwrap();
    let db = owned.handle();
    (set.setup)(db);
    assert_eq!(
        db.commit_seq().unwrap(),
        set.setup_commits,
        "{}: setup commits",
        set.name
    );
    let baseline = db.store_rows_for_test().unwrap();
    assert_inventory(&baseline);
    let delivered = recorder.delivered().len();
    let wakes = db.post_commit_wake_count();
    Leg {
        authority,
        owned,
        plan,
        recorder,
        baseline,
        delivered,
        wakes,
    }
}

/// Arms the failure once and returns the exact text it will carry.
pub fn arm(leg: &Leg, arm: &Arm) -> String {
    match arm {
        Arm::OneShot(text) => {
            leg.plan.arm_next_commit_failure_with_payload(text.clone());
            text.clone()
        }
        Arm::Intermittent => {
            leg.plan.arm_intermittent_commit_failure();
            INTERMITTENT_MARKER.to_owned()
        }
    }
}

/// Attempts the set's mutation, which must fail with exactly `expected`, the armed text.
pub fn attempt_fails(leg: &Leg, set: &Set, expected: &str) {
    match apply(leg.owned.handle(), &set.mutation) {
        Err(StorageError::Io(text)) => {
            assert_eq!(text, expected, "{}: the injected failure", set.name)
        }
        other => panic!("{}: expected the injected failure, got {other:?}", set.name),
    }
}

pub enum Panic {
    /// The commit panics on a thread with the name [`PANIC_THREAD`].
    NamedThread,
    /// The commit panics where the durability step would run.
    DurabilityStage,
}

pub const PANIC_THREAD: &str = "commit-matrix-committer";

/// Arms the panic once with `payload`; the receiver gets the named-thread notification.
pub fn arm_panic(leg: &Leg, kind: &Panic, payload: &str) -> mpsc::Receiver<()> {
    let (tx, rx) = mpsc::channel();
    match kind {
        Panic::NamedThread => {
            leg.plan
                .configure_panic_on_commit_for_named_thread(PANIC_THREAD, payload, tx);
            leg.plan.arm_commit_panic();
        }
        Panic::DurabilityStage => {
            leg.plan.configure_panic_at_durability_stage(payload);
            leg.plan.arm_panic_at_durability_stage();
        }
    }
    rx
}

/// Attempts the set's mutation, which must panic with exactly `payload`.
pub fn attempt_panics(
    leg: &Leg,
    set: &Set,
    kind: &Panic,
    payload: &str,
    notified: &mpsc::Receiver<()>,
) {
    let db = leg.owned.handle();
    let outcome = match kind {
        Panic::NamedThread => std::thread::scope(|scope| {
            std::thread::Builder::new()
                .name(PANIC_THREAD.to_owned())
                .spawn_scoped(scope, || apply(db, &set.mutation))
                .unwrap()
                .join()
        }),
        Panic::DurabilityStage => {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| apply(db, &set.mutation)))
        }
    };
    let thrown = outcome.expect_err("the armed commit must panic");
    let message = match thrown.downcast::<String>() {
        Ok(text) => *text,
        Err(other) => (*other
            .downcast_ref::<&str>()
            .expect("a string panic payload"))
        .to_owned(),
    };
    assert_eq!(message, payload, "{}: the injected panic", set.name);
    if matches!(kind, Panic::NamedThread) {
        assert!(
            notified.try_recv().is_ok(),
            "{}: the panic notified",
            set.name
        );
    }
}

/// The names the registration set would intern are still unknown to a catalog retained from
/// before the attempt.
pub fn assert_names_absent(catalog: &impl Catalog) {
    assert_eq!(catalog.label_id("Person").unwrap(), None);
    assert_eq!(catalog.propkey_id("age").unwrap(), None);
}

/// What a failed attempt must leave on the live handle: nothing stored, nothing published.
pub fn assert_nothing_left(leg: &Leg, set: &Set) {
    let db = leg.owned.handle();
    assert_eq!(
        db.store_rows_for_test().unwrap(),
        leg.baseline,
        "{}: rows",
        set.name
    );
    assert_eq!(db.commit_seq().unwrap(), set.setup_commits);
    assert_eq!(
        leg.recorder.delivered().len(),
        leg.delivered,
        "{}: no effect delivered",
        set.name
    );
    assert_eq!(
        db.post_commit_wake_count(),
        leg.wakes,
        "{}: no wake",
        set.name
    );
    assert!(!db.write_txn_active());
    assert_eq!(db.write_waiter_count(), 0);
    assert_eq!(db.write_waiter_reserved_bytes(), 0);
}

/// The lane is free: a write is admitted within a bound, then given back explicitly.
pub fn assert_lane_free(leg: &Leg) {
    let db = leg.owned.handle();
    let deadline = Deadline::after(Duration::from_secs(5));
    let txn = db
        .begin_write_controlled(&CancellationToken::new(), Some(deadline))
        .unwrap();
    txn.rollback();
    assert_eq!(db.write_waiter_count(), 0);
}

/// Closes the handle cleanly and opens the store again under strict recovery.
pub fn reopen(leg: Leg) -> (OwnedTemporaryDatabase<Database>, TemporaryCleanupAuthority) {
    let Leg {
        authority, owned, ..
    } = leg;
    drop(owned);
    let reopened = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    (reopened, authority)
}

/// After a retry: exactly one effect, at the next sequence, and the set's expected change, both on
/// the live handle and after a reopen.
pub fn assert_retry_whole(leg: Leg, set: &Set) {
    let next = set.setup_commits + 1;
    let (db, expected) = (leg.owned.handle(), (set.expected)());
    assert_eq!(
        leg.recorder.delivered()[leg.delivered..],
        [next],
        "{}: one effect",
        set.name
    );
    assert_eq!(db.commit_seq().unwrap(), next);
    let after = db.store_rows_for_test().unwrap();
    assert_eq!(
        diff(&leg.baseline, &after),
        expected,
        "{}: rows after the retry",
        set.name
    );
    let baseline = leg.baseline.clone();
    let (reopened, _authority) = reopen(leg);
    assert_eq!(reopened.handle().commit_seq().unwrap(), next);
    let rows = reopened.handle().store_rows_for_test().unwrap();
    assert_eq!(
        diff(&baseline, &rows),
        expected,
        "{}: rows after the reopen",
        set.name
    );
}

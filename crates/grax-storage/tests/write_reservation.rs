//! A foreground write transaction's governed memory: the reservation behind its logical byte
//! charge grows with the charge, and the governor returns to its prior value when the transaction
//! ends, before the next writer can be admitted.
#![cfg(unix)]

mod commit_matrix;

use commit_matrix::failure::{arm, arm_panic, assert_lane_free, start, Arm, Panic, PANIC_THREAD};
use commit_matrix::sets::{commit, stage, SETS};
use grax_core::{CancellationToken, Deadline, MemoryOwner, RelTypeId};
use grax_storage::{Database, StorageError, WriteLimits, WriteTxn};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

type Props = BTreeMap<grax_core::PropKeyId, grax_core::Value>;

const OWNERS: [MemoryOwner; 14] = [
    MemoryOwner::StoreCache,
    MemoryOwner::Dictionaries,
    MemoryOwner::Logging,
    MemoryOwner::ServerChannels,
    MemoryOwner::Query,
    MemoryOwner::OutputChannel,
    MemoryOwner::CacheBuild,
    MemoryOwner::WriteOverlay,
    MemoryOwner::EffectSet,
    MemoryOwner::EagerFrontier,
    MemoryOwner::DetachStaging,
    MemoryOwner::JobStaging,
    MemoryOwner::WriteWaiter,
    MemoryOwner::Unwind,
];

/// A database with no scheduler running, so every owner is quiescent between operations.
fn open(tag: &str) -> OwnedTemporaryDatabase<Arc<Database>> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new)).unwrap()
}

/// The governor total and every owner's bytes.
fn snapshot(db: &Database) -> (usize, Vec<usize>) {
    let gov = db.governor();
    (
        gov.in_use(),
        OWNERS.iter().map(|owner| gov.in_use_by(*owner)).collect(),
    )
}

fn overlay(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::WriteOverlay)
}

#[test]
fn an_empty_transaction_reserves_nothing_and_the_first_charge_reserves() {
    let owned = open("reservation-first");
    let db = owned.handle();
    let before = snapshot(db);
    let w = db.begin_write().unwrap();
    assert_eq!(
        snapshot(db),
        before,
        "an empty transaction reserves nothing"
    );
    w.create_node(vec![], Props::new()).unwrap();
    assert!(overlay(db) > 0);
    assert_eq!(overlay(db), w.mutation_progress().1 as usize);
    drop(w);
    assert_eq!(snapshot(db), before);
    owned.close().unwrap();
}

#[test]
fn the_reservation_equals_the_logical_byte_charge_as_the_write_grows() {
    let owned = open("reservation-growth");
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let mut last = 0;
    for _ in 0..5 {
        w.create_node(vec![], Props::new()).unwrap();
        let charged = w.mutation_progress().1 as usize;
        assert!(charged > last, "each node adds to the byte charge");
        assert_eq!(overlay(db), charged);
        last = charged;
    }
    drop(w);
    owned.close().unwrap();
}

#[test]
fn commit_returns_every_owner_to_its_prior_value() {
    let owned = open("reservation-commit");
    let db = owned.handle();
    let before = snapshot(db);
    let w = db.begin_write().unwrap();
    w.create_node(vec![], Props::new()).unwrap();
    assert!(overlay(db) > 0, "a reservation exists before the commit");
    w.commit().unwrap();
    assert_eq!(snapshot(db), before);
    owned.close().unwrap();
}

fn wait_until_queued(db: &Database) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while db.write_waiter_count() == 0 || db.write_waiter_reserved_bytes() == 0 {
        assert!(Instant::now() < deadline, "the second writer never queued");
        thread::yield_now();
    }
}

#[test]
fn a_queued_writer_never_sees_the_previous_reservation_when_it_is_admitted() {
    let owned = open("reservation-handover");
    let db = owned.handle().clone();
    let before = overlay(&db);
    for round in 0..200 {
        let first = db.begin_write().unwrap();
        first.create_node(vec![], Props::new()).unwrap();
        assert!(
            overlay(&db) > before,
            "the first writer holds a reservation"
        );
        let second = {
            let db = db.clone();
            thread::spawn(move || {
                let w = db.begin_write().unwrap();
                let seen = overlay(&db);
                drop(w);
                seen
            })
        };
        wait_until_queued(&db);
        if round % 2 == 0 {
            first.commit().unwrap();
        } else {
            first.rollback();
        }
        assert_eq!(second.join().unwrap(), before, "round {round}");
    }
    drop(db);
    owned.close().unwrap();
}

fn open_with_limits(tag: &str, limits: WriteLimits) -> OwnedTemporaryDatabase<Arc<Database>> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits).map(Arc::new)
    })
    .unwrap()
}

/// Puts a positive reservation on `w` and asserts it, so the exit route taken next cannot succeed
/// vacuously.
fn charged<'a>(db: &Database, w: WriteTxn<'a>) -> WriteTxn<'a> {
    w.create_node(vec![], Props::new()).unwrap();
    assert!(
        overlay(db) > 0,
        "the reservation is positive before the exit route"
    );
    w
}

fn panic_message(thrown: Box<dyn std::any::Any + Send>) -> String {
    match thrown.downcast::<String>() {
        Ok(text) => *text,
        Err(other) => (*other
            .downcast_ref::<&str>()
            .expect("a string panic payload"))
        .to_owned(),
    }
}

#[test]
fn rollback_returns_every_owner_to_its_prior_value() {
    let owned = open("reservation-rollback");
    let db = owned.handle();
    let before = snapshot(db);
    charged(db, db.begin_write().unwrap()).rollback();
    assert_eq!(snapshot(db), before);
    owned.close().unwrap();
}

#[test]
fn drop_returns_every_owner_to_its_prior_value() {
    let owned = open("reservation-drop");
    let db = owned.handle();
    let before = snapshot(db);
    drop(charged(db, db.begin_write().unwrap()));
    assert_eq!(snapshot(db), before);
    owned.close().unwrap();
}

#[test]
fn cancelled_expired_and_refused_entry_release_the_reservation() {
    let owned = open("reservation-control");
    let db = owned.handle();
    let before = snapshot(db);

    let token = CancellationToken::new();
    let w = charged(db, db.begin_write_controlled(&token, None).unwrap());
    token.cancel();
    assert!(overlay(db) > 0);
    assert!(matches!(w.commit(), Err(StorageError::Cancelled)));
    assert_eq!(snapshot(db), before, "cancelled");

    let deadline = Deadline::after(Duration::from_millis(30));
    let w = charged(
        db,
        db.begin_write_controlled(&CancellationToken::new(), Some(deadline))
            .unwrap(),
    );
    while !deadline.is_expired() {
        thread::yield_now();
    }
    assert!(overlay(db) > 0);
    assert!(matches!(w.commit(), Err(StorageError::DeadlineExceeded)));
    assert_eq!(snapshot(db), before, "expired");

    let w = charged(db, db.begin_write().unwrap());
    let refused =
        w.commit_with_fallible_entry(|| Err(StorageError::Corrupt("entry refused".into())));
    assert!(matches!(refused, Err(StorageError::Corrupt(reason)) if reason == "entry refused"));
    assert_eq!(snapshot(db), before, "refused entry");
    owned.close().unwrap();
}

#[test]
fn a_failed_commit_releases_a_positive_reservation() {
    let set = &SETS[0];
    let leg = start(set, "reservation-failed-commit");
    let db = leg.owned.handle();
    let before = snapshot(db);
    let expected = arm(&leg, &Arm::OneShot("injected commit failure".to_owned()));
    let txn = stage(db, &set.mutation);
    assert!(overlay(db) > 0, "the reservation is positive before commit");
    match commit(txn) {
        Err(StorageError::Io(text)) => assert_eq!(text, expected),
        other => panic!("expected the injected failure, got {other:?}"),
    }
    assert_eq!(snapshot(db), before);
    assert_lane_free(&leg);
}

fn panic_releases(kind: Panic, tag: &str) {
    let set = &SETS[0];
    let leg = start(set, tag);
    let db = leg.owned.handle();
    let before = snapshot(db);
    let payload = format!("injected panic: {tag}");
    let notified = arm_panic(&leg, &kind, &payload);
    let attempt = || {
        let txn = stage(db, &set.mutation);
        assert!(overlay(db) > 0, "the reservation is positive before commit");
        commit(txn)
    };
    let outcome = match kind {
        Panic::NamedThread => thread::scope(|scope| {
            thread::Builder::new()
                .name(PANIC_THREAD.to_owned())
                .spawn_scoped(scope, attempt)
                .unwrap()
                .join()
        }),
        Panic::DurabilityStage => std::panic::catch_unwind(std::panic::AssertUnwindSafe(attempt)),
    };
    let thrown = outcome.expect_err("the armed commit must panic");
    assert_eq!(panic_message(thrown), payload);
    if matches!(kind, Panic::NamedThread) {
        assert!(notified.try_recv().is_ok(), "the panic notified");
    }
    assert_eq!(snapshot(db), before);
    assert_lane_free(&leg);
}

#[test]
fn a_commit_panic_on_a_named_thread_releases_a_positive_reservation() {
    panic_releases(Panic::NamedThread, "reservation-panic-thread");
}

#[test]
fn a_commit_panic_at_the_durability_stage_releases_a_positive_reservation() {
    panic_releases(Panic::DurabilityStage, "reservation-panic-durability");
}

#[test]
fn an_in_flight_unwind_releases_a_positive_reservation() {
    let owned = open("reservation-unwind");
    let db = owned.handle();
    let before = snapshot(db);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _w = charged(db, db.begin_write().unwrap());
        panic!("statement unwind");
    }));
    let thrown = outcome.expect_err("the closure panics");
    assert_eq!(panic_message(thrown), "statement unwind");
    assert_eq!(snapshot(db), before);
    let deadline = Deadline::after(Duration::from_secs(5));
    db.begin_write_controlled(&CancellationToken::new(), Some(deadline))
        .unwrap()
        .rollback();
    owned.close().unwrap();
}

#[test]
fn successful_ingest_holds_batch_and_accumulator_then_only_the_batch_charge() {
    let owned = open("reservation-ingest");
    let db = owned.handle();
    let before = snapshot(db);
    let w = db.begin_write().unwrap();
    let a = w.create_node(vec![], Props::new()).unwrap();
    let b = w.create_node(vec![], Props::new()).unwrap();
    let charged_before = w.mutation_progress().1 as usize;
    assert!(charged_before > 0);
    assert_eq!(overlay(db), charged_before);
    w.ingest(|batch| {
        batch.create_edge(a, b, RelTypeId(0), Props::new())?;
        let batch_charge = w.mutation_progress().1 as usize;
        assert!(batch_charge > charged_before, "the edge raised the charge");
        assert!(
            overlay(db) > batch_charge,
            "the accumulator shares the class on top of the charge"
        );
        Ok(())
    })
    .unwrap();
    let remaining = w.mutation_progress().1 as usize;
    assert_eq!(
        overlay(db),
        remaining,
        "only the transaction charge remains"
    );
    assert!(overlay(db) > 0);
    w.commit().unwrap();
    assert_eq!(snapshot(db), before);
    owned.close().unwrap();
}

#[test]
fn a_commit_refused_by_an_earlier_cap_crossing_releases_the_reservation_it_kept() {
    let limits = WriteLimits {
        max_write_mutations: 6,
        ..WriteLimits::default()
    };
    let owned = open_with_limits("reservation-poisoned", limits);
    let db = owned.handle();
    let before = snapshot(db);
    let w = charged(db, db.begin_write().unwrap());
    let refused = (0..8).find_map(|_| w.create_node(vec![], Props::new()).err());
    assert!(matches!(refused, Some(StorageError::WriteTooLarge { .. })));
    assert!(
        overlay(db) > 0,
        "a poisoned transaction keeps its reservation"
    );
    assert!(matches!(
        w.commit(),
        Err(StorageError::WriteTooLarge { .. })
    ));
    assert_eq!(snapshot(db), before);
    owned.close().unwrap();
}

#[test]
fn dropping_every_handle_leaves_a_retained_governor_at_zero() {
    let owned = open("reservation-close");
    let db = owned.handle();
    let governor = db.governor().clone();
    let before = snapshot(db);
    drop(charged(db, db.begin_write().unwrap()));
    assert_eq!(snapshot(db), before, "restored while the database is open");
    owned.close().unwrap();
    assert_eq!(governor.in_use(), 0);
    assert!(OWNERS.iter().all(|owner| governor.in_use_by(*owner) == 0));
}

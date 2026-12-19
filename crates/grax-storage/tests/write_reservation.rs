//! A foreground write transaction's governed memory: the reservation behind its logical byte
//! charge grows with the charge, and the governor returns to its prior value when the transaction
//! ends, before the next writer can be admitted.
#![cfg(unix)]

use grax_core::MemoryOwner;
use grax_storage::Database;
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

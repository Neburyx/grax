//! Concurrency / snapshot-isolation gate (phase-1). The single-threaded oracle can't reach these:
//! a reader at snapshot `S` must see exactly the state at `commit_seq S` even while a writer commits
//! past it (no torn/half-applied commit ever visible), concurrent writers must serialize through the
//! `WriteGate` without losing or corrupting a commit, and the `TxnRegistry` admission must hold and
//! never leak a handle under contention. std-threads stress (loom model-checking is P7).
#![cfg(unix)]

use grax_core::RelTypeId;
use grax_storage::{Database, StorageError, WriteLimits};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;

type Props = BTreeMap<grax_core::PropKeyId, grax_core::Value>;

/// A held read snapshot is frozen at its `commit_seq`: it never observes a concurrent writer's
/// commits, while a fresh read does. This is the MVCC boundary the single-threaded oracle can't test.
#[test]
fn snapshot_isolation_under_concurrent_writer() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("iso").unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
            .unwrap();
    let db = owned.handle();
    for _ in 0..5 {
        db.create_node(vec![], Props::new()).unwrap();
    }

    let held = db.begin_read().unwrap();
    let snap_nodes = held.snapshot().unwrap().node_count().unwrap();
    let snap_seq = held.commit_seq();
    assert_eq!(snap_nodes, 5);

    let dbw = db.clone();
    let writer = thread::spawn(move || {
        for _ in 0..50 {
            dbw.create_node(vec![], Props::new()).unwrap();
        }
    });
    writer.join().unwrap();

    // The held snapshot is frozen — it does NOT see the 50 new nodes / advanced commit_seq.
    assert_eq!(
        held.snapshot().unwrap().node_count().unwrap(),
        snap_nodes,
        "held snapshot must not observe concurrent commits"
    );
    assert_eq!(held.commit_seq(), snap_seq);
    // A fresh read sees the new durable state.
    assert_eq!(db.node_count().unwrap(), 55);
    assert!(db.commit_seq().unwrap() > snap_seq);

    drop(held);
    owned.close().unwrap();
}

/// Under a continuously-churning writer, every reader snapshot is internally consistent — the
/// derived rows and counters always agree with the records (a torn/half-applied commit would fail
/// `verify_consistency_for_test`), and `commit_seq` never goes backwards. The writer is paced by the
/// reads: a verification scans the whole database, so a writer left to run would make each one slower
/// than the last, without bound where an engine commits quickly. Each reader also reads until the
/// writer has committed while it was reading, so the reads cannot all miss the writer.
#[test]
fn readers_never_observe_a_torn_commit() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("torn").unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
            .unwrap();
    let db = owned.handle();
    db.create_node(vec![], Props::new()).unwrap(); // seed

    let stop = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicU64::new(0));
    let commits = Arc::new(AtomicU64::new(0));
    let dbw = db.clone();
    let stopw = stop.clone();
    let readsw = reads.clone();
    let commitsw = commits.clone();
    let writer = thread::spawn(move || {
        let mut prev = None;
        let mut added = 0;
        while !stopw.load(Ordering::Relaxed) {
            // At most this many additions ahead of the reads finished so far.
            if added >= readsw.load(Ordering::Relaxed) + 16 {
                thread::yield_now();
                continue;
            }
            added += 1;
            let a = dbw.create_node(vec![], Props::new()).unwrap();
            commitsw.fetch_add(1, Ordering::Release);
            if let Some(p) = prev {
                dbw.create_edge(p, a, RelTypeId(0), Props::new()).unwrap();
            }
            prev = Some(a);
        }
    });

    let mut readers = Vec::new();
    for _ in 0..3 {
        let dbr = db.clone();
        let readsr = reads.clone();
        let commitsr = commits.clone();
        readers.push(thread::spawn(move || {
            let mut last_seq = 0;
            let commits_before = commitsr.load(Ordering::Acquire);
            let mut done = 0;
            while done < 400 || commitsr.load(Ordering::Acquire) < commits_before + 4 {
                assert!(
                    done < 20_000,
                    "the writer made no progress while this reader read"
                );
                done += 1;
                dbr.verify_consistency_for_test()
                    .expect("a concurrent reader must never see a torn commit");
                let s = dbr.commit_seq().unwrap();
                assert!(s >= last_seq, "commit_seq must be monotonic for a reader");
                last_seq = s;
                readsr.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    for r in readers {
        r.join().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();

    assert!(
        db.edge_count().unwrap() > 0,
        "the reads had no edge to check"
    );
    db.verify_consistency_for_test().unwrap();
    owned.close().unwrap();
}

/// Concurrent writers serialize through the `WriteGate`: every commit lands (none lost or
/// double-counted), `commit_seq` equals the total, and the store stays consistent — no writer race.
#[test]
fn concurrent_writers_serialize_without_corruption() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("writers").unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
            .unwrap();
    let db = owned.handle();
    const WRITERS: u64 = 4;
    const PER: u64 = 25;

    let mut handles = Vec::new();
    for _ in 0..WRITERS {
        let dbw = db.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..PER {
                dbw.create_node(vec![], Props::new()).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(
        db.node_count().unwrap(),
        WRITERS * PER,
        "every commit landed exactly once"
    );
    assert_eq!(
        db.commit_seq().unwrap(),
        WRITERS * PER,
        "commit_seq == total committed writes"
    );
    db.verify_consistency_for_test().unwrap();
    owned.close().unwrap();
}

/// The read-txn registry admits + unregisters atomically under contention: after a storm of
/// concurrent open/close (against a small cap that forces `Busy` rejections), **no handle leaks** —
/// the open-read count returns to zero.
#[test]
fn read_admission_no_leak_under_contention() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("admission").unwrap());
    let limits = WriteLimits {
        max_open_read_txns: 4,
        ..WriteLimits::default()
    };
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits).map(Arc::new)
    })
    .unwrap();
    let db = owned.handle();

    let admitted = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();
    for _ in 0..8 {
        let dbr = db.clone();
        let admitted = admitted.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..300 {
                match dbr.begin_read() {
                    Ok(rt) => {
                        // touch the snapshot, then release
                        rt.snapshot().unwrap().node_count().unwrap();
                        admitted.fetch_add(1, Ordering::Relaxed);
                        drop(rt);
                    }
                    // a rejection under contention is expected and fine
                    Err(StorageError::Busy { .. }) => {}
                    Err(error) => panic!("a read was refused for another reason: {error:?}"),
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert!(admitted.load(Ordering::Relaxed) > 0, "no read was admitted");

    // The limit is reached whatever the storm above did.
    let held: Vec<_> = (0..4).map(|_| db.begin_read().unwrap()).collect();
    let fifth = db.begin_read().map(|_| ());
    assert!(matches!(fifth, Err(StorageError::Busy { .. })), "{fifth:?}");
    drop(held);

    assert_eq!(
        db.open_read_txn_count(),
        0,
        "every admitted read handle must have unregistered — no leak under contention"
    );
    owned.close().unwrap();
}

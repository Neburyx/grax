mod phase5_storage {
    //! Phase 5 Slice 01 acceptance tests — Arc-owned database core and counted snapshot leases.
    //!
    //! Behavioral proofs of the storage-ownership foundation, hardened for the Slice 01 review:
    //!   1. `Database` is a cheap cloneable handle over one shared core; a live clone **or** a live
    //!      snapshot keeps path ownership; a snapshot retained after every handle is dropped stays
    //!      operational (not merely present).
    //!   2. Every public snapshot-producing entry point is admission-checked against `max_open_read_txns`
    //!      (blocker 1) — the full public inventory is enumerated here.
    //!   3. A snapshot-backed cursor shares its source view's refcounted pin (blocker 2/round 3): it
    //!      charges no second slot, may outlive the view, and keeps the slot + path ownership occupied
    //!      until its terminal result or drop. `std::mem::forget`-ing an unfinished cursor keeps the
    //!      slot occupied forever (fail closed); a finished cursor has already released its share. The
    //!      forget case runs in a subprocess whose output must show it reached its last assertion.
    //!      Cursors stay opaque (no range/txn can be extracted).
    //!   4. Closing/dropping is idempotent; concurrent acquisition never exceeds the cap even transiently.
    #![forbid(unsafe_code)]

    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use grax_core::{EdgeId, LabelId, PropMap, RelTypeId};
    use grax_storage::{
        Availability, Database, ReadTxn, SnapshotLease, SnapshotRead, StorageError,
        TraversalScanProduct, WriteLimits,
    };
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryConstructionError,
        TemporaryDatabaseTarget,
    };

    fn is_busy<T>(r: Result<T, StorageError>) -> bool {
        matches!(r, Err(StorageError::Busy { .. }))
    }

    fn is_database_busy(e: Option<StorageError>) -> bool {
        matches!(e, Some(StorageError::DatabaseBusy { .. }))
    }

    fn is_owned_database_busy(e: Option<TemporaryConstructionError<StorageError>>) -> bool {
        matches!(
            e,
            Some(TemporaryConstructionError::ConstructorFailed {
                source: StorageError::DatabaseBusy { .. },
                ..
            })
        )
    }

    fn cap1(path: &Path) -> Result<Database, StorageError> {
        Database::create_with_limits(
            path,
            WriteLimits {
                max_open_read_txns: 1,
                ..WriteLimits::default()
            },
        )
    }

    /// Clones share one backend/path/UUID; a clone or a snapshot outlives the original handle; a live
    /// clone or a live snapshot lease alone keeps path ownership; a snapshot retained after **every**
    /// handle is dropped is still fully operational; once all are gone, reopen preserves lineage. Also
    /// pins the promised `Clone + Send + Sync + 'static` / `Send + 'static` seam.
    #[test]
    fn database_clones_share_backend_path_and_uuid() {
        // --- compile-time seam (Phase 5 producer thread) ---
        fn assert_clone_send_sync_static<T: Clone + Send + Sync + 'static>() {}
        fn assert_send_static<T: Send + 'static>() {}
        assert_clone_send_sync_static::<Database>();
        assert_send_static::<SnapshotLease>();
        assert_send_static::<ReadTxn>();

        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("clones").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let uuid = db.database_id();
        db.create_node(vec![], PropMap::new()).unwrap();

        // A clone reopens nothing: same persisted UUID, same durable data.
        let db2 = db.clone();
        assert_eq!(db2.database_id(), uuid);
        assert_eq!(db2.node_count().unwrap(), 1);

        // A snapshot taken from the clone.
        let snap = db2.begin_read().unwrap();

        // Dropping the ORIGINAL handle invalidates neither the clone nor the snapshot.
        drop(owned);
        assert_eq!(db2.node_count().unwrap(), 1);
        assert!(snap.snapshot().is_some());

        // A live clone + live snapshot keep path ownership: an independent reopen is DatabaseBusy.
        assert!(is_owned_database_busy(
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).err()
        ));

        // Drop the last Database handle. The snapshot LEASE alone must still keep path ownership AND be
        // fully operational — it can still read the durable data through its own view, not merely exist.
        drop(db2);
        assert!(
        is_owned_database_busy(
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).err()
        ),
        "a live snapshot lease must keep the path lock alive after all Database handles are gone"
    );
        let view = snap.snapshot().expect("retained snapshot is still open");
        assert_eq!(
            view.node_count().unwrap(),
            1,
            "a retained snapshot must remain operational after all Database handles are dropped"
        );
        assert_eq!(
            view.all_nodes_cursor(None).unwrap().count(),
            1,
            "a cursor opened from a retained snapshot must still stream the durable data"
        );

        // Once the last lease is gone, reopen succeeds and preserves the lineage UUID + data.
        drop(snap);
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(reopened.database_id(), uuid);
        assert_eq!(reopened.node_count().unwrap(), 1);
        reopened_owned.close().unwrap();
    }

    /// With `max_open_read_txns = 1`: the first lease makes the count exactly one; every other
    /// snapshot-producing entry point returns a stable `Busy` without leaking a slot; dropping the lease
    /// (including via a shared clone and via panic-unwind) returns the count to zero.
    #[test]
    fn snapshot_lease_drop_releases_storage_slot() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("dropslot").unwrap());
        let owned = OwnedTemporaryDatabase::create(&authority, cap1).unwrap();
        let db = owned.handle();
        assert_eq!(db.open_read_txn_count(), 0);

        // First leased snapshot -> exactly one.
        let v1 = db.snapshot_read().unwrap();
        assert_eq!(db.open_read_txn_count(), 1);

        // Every other snapshot-producing public entry point is admission-checked -> Busy, no extra slot.
        assert!(is_busy(db.snapshot_read()));
        assert!(is_busy(db.catalog()));
        assert!(is_busy(db.begin_read()));
        assert_eq!(
            db.open_read_txn_count(),
            1,
            "rejected acquisitions must not leak a slot"
        );

        // Dropping the lease returns the count to zero; a subsequent snapshot succeeds.
        drop(v1);
        assert_eq!(db.open_read_txn_count(), 0);
        let v2 = db.snapshot_read().unwrap();
        assert_eq!(db.open_read_txn_count(), 1);
        drop(v2);
        assert_eq!(db.open_read_txn_count(), 0);

        // The registry is shared across clones: a snapshot from a clone counts against the same cap.
        let db2 = db.clone();
        let r = db2.begin_read().unwrap();
        assert_eq!(db.open_read_txn_count(), 1);
        assert!(is_busy(db.begin_read()));
        drop(r);
        assert_eq!(db.open_read_txn_count(), 0);
        drop(db2);

        // Panic-unwind path: a lease dropped while unwinding still frees exactly its slot.
        let result = catch_unwind(AssertUnwindSafe(|| {
            let _held = db.snapshot_read().unwrap();
            assert_eq!(db.open_read_txn_count(), 1);
            panic!("boom");
        }));
        assert!(result.is_err());
        assert_eq!(
            db.open_read_txn_count(),
            0,
            "a lease dropped on panic-unwind must not leak its slot"
        );

        owned.close().unwrap();
    }

    /// Explicit close drops the read snapshot and frees the slot; a second close (and drop after close)
    /// is a no-op (no underflow / double-unregister / panic); a closed handle exposes no usable view and
    /// does not release the path lock; a freed slot is reusable.
    #[test]
    fn snapshot_lease_close_is_idempotent() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("close").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        assert_eq!(db.open_read_txn_count(), 0);

        let mut rt = db.begin_read().unwrap();
        assert_eq!(db.open_read_txn_count(), 1);
        assert!(rt.snapshot().is_some());

        // Explicit close: drops the live snapshot, returns the count to zero.
        rt.close();
        assert_eq!(db.open_read_txn_count(), 0);
        // The closed owner cannot expose a usable snapshot product.
        assert!(rt.snapshot().is_none());

        // A second close is a no-op: no underflow, double-unregister, or panic.
        rt.close();
        assert_eq!(db.open_read_txn_count(), 0);

        // Closing a read handle must NOT release the database path lock (the Database still owns it).
        assert!(
            is_owned_database_busy(
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).err()
            ),
            "closing a read txn must not release the path lock held by the live Database"
        );

        // A new read can acquire the released slot.
        let rt2 = db.begin_read().unwrap();
        assert_eq!(db.open_read_txn_count(), 1);
        drop(rt2);
        assert_eq!(db.open_read_txn_count(), 0);

        // Dropping an already-closed handle is also a no-op (Drop delegates to the same close path).
        drop(rt);
        assert_eq!(db.open_read_txn_count(), 0);

        owned.close().unwrap();
    }

    /// `ReadTxn` owns one explicit snapshot product for its entire open lifetime: it neither opens a
    /// second snapshot nor changes visibility across a later commit, and releases exactly once on drop.
    #[test]
    fn read_txn_owns_one_stable_snapshot_until_drop() {
        fn assert_send_static<T: Send + 'static>() {}

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("read-txn-into-view").unwrap(),
        );
        let owned = OwnedTemporaryDatabase::create(&authority, cap1).unwrap();
        let db = owned.handle();
        let first = db.create_node(vec![], PropMap::new()).unwrap();
        let original_seq = db.commit_seq().unwrap();
        assert_eq!(db.node_count().unwrap(), 1);
        assert_eq!(db.open_read_txn_count(), 0);

        let read_txn = db.begin_read().unwrap();
        assert_eq!(read_txn.commit_seq(), original_seq);
        let original_view = read_txn.snapshot().expect("new read transaction is open");
        assert_eq!(original_view.commit_seq().unwrap(), original_seq);
        assert_eq!(original_view.node_count().unwrap(), 1);
        assert!(original_view
            .node(first, db.database_id())
            .unwrap()
            .is_some());
        assert_eq!(db.open_read_txn_count(), 1);

        assert_send_static::<SnapshotRead>();

        match db.begin_read() {
            Err(StorageError::Busy { .. }) => {}
            Err(other) => panic!("second read returned {other:?}, expected StorageError::Busy"),
            Ok(_) => panic!("second read unexpectedly acquired the only snapshot slot"),
        }
        assert_eq!(db.open_read_txn_count(), 1);

        let writer = db.begin_write().unwrap();
        let second = writer.create_node(vec![], PropMap::new()).unwrap();
        assert_eq!(writer.local_read().node_count().unwrap(), 2);
        let later_seq = writer.commit().unwrap();
        assert_eq!(later_seq, original_seq + 1);

        let current = db.begin_write().unwrap();
        assert_eq!(current.local_read().node_count().unwrap(), 2);
        assert!(current
            .local_read()
            .node(second, db.database_id())
            .unwrap()
            .is_some());
        current.rollback();

        let held = read_txn.snapshot().expect("read transaction remains open");
        assert_eq!(held.commit_seq().unwrap(), original_seq);
        assert_eq!(held.node_count().unwrap(), 1);
        assert!(held.node(first, db.database_id()).unwrap().is_some());
        assert!(held.node(second, db.database_id()).unwrap().is_none());
        assert_eq!(db.open_read_txn_count(), 1);

        drop(read_txn);
        assert_eq!(db.open_read_txn_count(), 0);

        let fresh = db.begin_read().unwrap();
        assert_eq!(db.open_read_txn_count(), 1);
        assert_eq!(fresh.commit_seq(), later_seq);
        let fresh_view = fresh.snapshot().expect("fresh read transaction is open");
        assert_eq!(fresh_view.commit_seq().unwrap(), later_seq);
        assert_eq!(fresh_view.node_count().unwrap(), 2);
        assert!(fresh_view.node(first, db.database_id()).unwrap().is_some());
        assert!(fresh_view.node(second, db.database_id()).unwrap().is_some());
        drop(fresh);
        assert_eq!(db.open_read_txn_count(), 0);

        let mut closed = db.begin_read().unwrap();
        assert_eq!(db.open_read_txn_count(), 1);
        closed.close();
        assert_eq!(db.open_read_txn_count(), 0);
        closed.close();
        assert_eq!(db.open_read_txn_count(), 0);
        assert!(closed.snapshot().is_none());
        assert_eq!(db.open_read_txn_count(), 0);

        drop(closed);
        owned.close().unwrap();
    }

    /// Blocker 1, full public inventory: with one lease held at `max_open_read_txns = 1`, **every**
    /// public method that opens a read snapshot returns `Busy` and opens no extra read snapshot (the
    /// registry count stays exactly one). If a new snapshot-producing method is added and not routed
    /// through the counted lease, this test must be extended to cover it.
    #[test]
    fn every_public_snapshot_helper_is_admission_checked() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("inventory").unwrap());
        let owned = OwnedTemporaryDatabase::create(&authority, cap1).unwrap();
        let db = owned.handle();
        let n = db.create_node(vec![], PropMap::new()).unwrap();

        let held = db.snapshot_read().unwrap();
        assert_eq!(db.open_read_txn_count(), 1);

        // The complete public snapshot-producing inventory (each opens a read snapshot internally).
        assert!(is_busy(db.snapshot_read()), "read_view");
        assert!(is_busy(db.catalog()), "catalog");
        assert!(is_busy(db.begin_read()), "begin_read");
        assert!(is_busy(db.node(n)), "node");
        assert!(is_busy(db.edge(EdgeId(1))), "edge");
        assert!(is_busy(db.out_neighbors(n)), "out_neighbors");
        assert!(is_busy(db.degree(n, 0, RelTypeId(0))), "degree");
        assert!(is_busy(db.node_count()), "node_count");
        assert!(is_busy(db.edge_count()), "edge_count");
        assert!(is_busy(db.commit_seq()), "commit_seq");
        // graph-statistics convenience readers (all route through the counted read_view).
        assert!(
            is_busy(db.label_cardinality(LabelId(0))),
            "label_cardinality"
        );
        assert!(is_busy(db.reltype_count(RelTypeId(0))), "reltype_count");
        assert!(is_busy(db.degree_sum(RelTypeId(0))), "degree_sum");
        assert!(is_busy(db.avg_degree(None)), "avg_degree");
        assert!(
            is_busy(db.max_degree_upper_bound()),
            "max_degree_upper_bound"
        );
        // scheduler-facing catalog reads (their read precheck goes through the counted lease).
        assert!(is_busy(db.due_index_jobs()), "due_index_jobs");
        assert!(
            is_busy(db.reclaim_failed_generations()),
            "reclaim_failed_generations"
        );
        assert!(
            is_busy(db.prune_index_job_history()),
            "prune_index_job_history"
        );
        // doc-hidden diagnostic seams are routed through the counted lease too.
        assert!(
            is_busy(db.verify_consistency_for_test()),
            "verify_consistency"
        );
        assert!(
            is_busy(db.backend_stored_bytes_for_test()),
            "backend_stored_bytes"
        );
        assert!(is_busy(db.space_report_for_test()), "space_report");
        assert!(
            is_busy(db.lifecycle_measurements()),
            "lifecycle_measurements"
        );

        assert_eq!(
            db.open_read_txn_count(),
            1,
            "no rejected helper opened or leaked an extra snapshot"
        );

        drop(held);
        assert_eq!(db.open_read_txn_count(), 0);
        // With the slot free, one of the helpers succeeds again (routing is not a permanent block).
        assert_eq!(db.node_count().unwrap(), 1);
        assert_eq!(db.open_read_txn_count(), 0);

        owned.close().unwrap();
    }

    /// Ordinary shared ownership (Slice 01 review round 3): a snapshot-backed cursor shares its source
    /// view's pin, so (a) it charges no second slot; (b) it stays operational after the view — and even
    /// the last `Database` handle — is dropped; (c) its pin keeps the one slot **and** path ownership
    /// occupied for the cursor's whole life; (d) dropping the final cursor releases both exactly once.
    #[test]
    fn snapshot_cursor_shares_pin_and_outlives_view() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("cursor-pin").unwrap());
        let owned = OwnedTemporaryDatabase::create(&authority, cap1).unwrap();
        let db = owned.handle();
        db.create_node(vec![], PropMap::new()).unwrap();
        db.create_node(vec![], PropMap::new()).unwrap();

        let view = db.snapshot_read().unwrap();
        assert_eq!(db.open_read_txn_count(), 1);

        // The cursor shares the view's pin — no second slot is charged.
        let mut cursor = view.all_nodes_cursor(None).unwrap();
        assert_eq!(
            db.open_read_txn_count(),
            1,
            "a cursor derived from a view shares its pin; no extra slot"
        );

        // The cursor may safely outlive the view: dropping the view keeps the slot occupied via the pin.
        drop(view);
        assert_eq!(
            db.open_read_txn_count(),
            1,
            "the cursor's pin share keeps the slot occupied after the view is dropped"
        );
        assert!(
            matches!(cursor.next(), Some(Ok(_))),
            "cursor is still operational"
        );
        assert!(
            is_busy(db.begin_read()),
            "a second reader is refused while the cursor still holds the only slot"
        );

        // Drop the last Database handle too — the cursor's pin (owning Arc<DatabaseInner>) keeps path
        // ownership, so an independent reopen is still DatabaseBusy.
        drop(owned);
        assert!(
            is_owned_database_busy(
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).err()
            ),
            "the cursor's pin must keep path ownership after all Database handles are dropped"
        );

        // Dropping the final holder (the cursor) releases the slot and path ownership exactly once.
        drop(cursor);
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
                .expect("path released after the final cursor drops");
        let reopened = reopened_owned.handle();
        assert_eq!(
            reopened.open_read_txn_count(),
            0,
            "slot released exactly once"
        );
        reopened_owned.close().unwrap();
    }

    /// Reviewer test (round 3): a safe `std::mem::forget(cursor)` must **fail closed** — the forgotten
    /// cursor keeps its snapshot registration and path ownership permanently, rather than fail open
    /// (freeing the slot while the leaked range still pins the snapshot). The intentional leak is
    /// run in a **subprocess** so it dies with that child and never contaminates this test process; the
    /// parent asserts the child observed the fail-closed behavior and exited cleanly.
    #[test]
    fn forgotten_cursor_pins_slot_fail_closed() {
        const CHILD_ENV: &str = "GRAX_SLICE01_FORGET_CHILD";
        const PATH_ENV: &str = "GRAX_SLICE01_FORGET_PATH";
        const CHILD_TEST: &str = "phase5_storage::forgotten_cursor_pins_slot_fail_closed";
        const CHILD_VERIFIED: &str = "forgotten cursor child verified fail-closed";

        if std::env::var(CHILD_ENV).is_ok() {
            // ---- CHILD: run the intentional leak; a failed assertion exits nonzero. ----
            let path = PathBuf::from(std::env::var(PATH_ENV).expect("child path env"));
            let db = cap1(&path).unwrap();
            db.create_node(vec![], PropMap::new()).unwrap();

            let view = db.snapshot_read().unwrap();
            assert_eq!(db.open_read_txn_count(), 1);
            let cursor = view.all_nodes_cursor(None).unwrap();
            // Forgetting the cursor forgets its pin share too, so the slot must stay occupied forever and
            // the leaked range keeps the same snapshot pinned (fail closed).
            std::mem::forget(cursor);
            drop(view); // the lease drops, but the forgotten cursor still holds a pin share.

            // (1) the registry slot remains occupied after forgetting the cursor and dropping the view.
            assert_eq!(
                db.open_read_txn_count(),
                1,
                "forgotten cursor must keep the slot occupied (fail closed, not fail open)"
            );
            // (2) a second read is refused.
            assert!(
                is_busy(db.snapshot_read()),
                "a second read must be Busy while the forgotten cursor pins the slot"
            );
            // (3) path ownership remains held even after the last Database handle drops (the forgotten
            //     pin owns Arc<DatabaseInner>).
            drop(db);
            assert!(
            is_database_busy(Database::open(&path).err()),
            "the forgotten cursor's pin must keep path ownership after all Database handles drop"
        );
            // Only reached when every assertion above held; the parent requires this line, so a child
            // that ran no test or returned early cannot pass.
            println!("{CHILD_VERIFIED}");
            // Child exits normally; the OS reclaims the leaked snapshot/slot on process exit.
            return;
        }

        // ---- PARENT: re-invoke this exact test in a subprocess. ----
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("forget-child").unwrap(),
        );
        let path = authority.path().unwrap();
        let exe = std::env::current_exe().expect("test binary path");
        let output = std::process::Command::new(exe)
            .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads=1"])
            .env(CHILD_ENV, "1")
            .env(PATH_ENV, &path)
            .output()
            .expect("spawn child test process");
        // The child dies here, releasing the leaked file's OS lock; clean it up.
        authority.checked_cleanup().unwrap();
        assert!(
            output.status.success(),
            "child (mem::forget fail-closed scenario) failed.\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains(CHILD_VERIFIED)
                && stdout.contains("test result: ok. 1 passed"),
            "child exited 0 but did not run and pass the fail-closed scenario.\nstdout:\n{stdout}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stderr),
        );
    }

    /// Reviewer test 6 (corrected measurement): under real concurrent acquisition, the number of
    /// **actually-open** storage snapshots never exceeds `max_open_read_txns` at any instant.
    ///
    /// The measure is the registry's own counter (`open_read_txn_count`), which brackets the true
    /// snapshot lifetime *from the outside*: it is incremented in `reserve_read` **before** the storage
    /// snapshot is opened and decremented at unregister **after** the snapshot's transaction is dropped
    /// (`SnapshotLease::drop` does `drop(txn); unregister()` in that order). So at every instant it is
    /// an *upper bound* on the number of open snapshots, and it is itself capped at `CAP` by the atomic
    /// reservation — hence `count <= CAP` proves `open snapshots <= CAP`. (The previous version counted
    /// with an ad-hoc counter incremented *after* open and decremented *before* drop, i.e. strictly
    /// inside the snapshot's lifetime, which undercounts and cannot prove the bound.) A monitor thread
    /// samples the registry counter in a tight loop; a `Barrier` forces genuine contention so the cap is
    /// provably binding (`Busy` rejections occur).
    #[test]
    fn concurrent_acquisition_never_exceeds_cap() {
        const CAP: u64 = 3;
        const THREADS: usize = 8;
        const ITERS: usize = 300;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("concurrent-cap").unwrap(),
        );
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(
                path,
                WriteLimits {
                    max_open_read_txns: CAP,
                    ..WriteLimits::default()
                },
            )
        })
        .unwrap();
        let db = Arc::new(owned.handle().clone());
        db.create_node(vec![], PropMap::new()).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let max_seen = Arc::new(AtomicU64::new(0));
        let busy_seen = Arc::new(AtomicU64::new(0));
        let engine_max_seen = Arc::new(AtomicU64::new(0));
        let start = Arc::new(Barrier::new(THREADS + 1)); // workers + monitor start together

        // Monitor: the precise measure. `open_read_txn_count` is an at-every-instant upper bound on open
        // snapshots and is capped at CAP by construction, so this can never spuriously fail — but it
        // *would* catch any transient over-cap.
        let monitor = {
            let db = Arc::clone(&db);
            let stop = Arc::clone(&stop);
            let max_seen = Arc::clone(&max_seen);
            let engine_max_seen = Arc::clone(&engine_max_seen);
            let start = Arc::clone(&start);
            thread::spawn(move || {
                start.wait();
                while !stop.load(Ordering::Relaxed) {
                    let c = db.open_read_txn_count();
                    max_seen.fetch_max(c, Ordering::Relaxed);
                    assert!(
                        c <= CAP,
                        "registry reported {c} concurrent snapshots > cap {CAP}"
                    );
                    // The registry's count is the one that enforces the cap, so ask the engine too.
                    let Ok(Availability::Available(held)) = db.store_signals().snapshot_count
                    else {
                        panic!("the engine must count its snapshots");
                    };
                    engine_max_seen.fetch_max(held, Ordering::Relaxed);
                    assert!(held <= CAP, "the engine holds {held} snapshots > cap {CAP}");
                }
            })
        };

        let workers: Vec<_> = (0..THREADS)
            .map(|_| {
                let db = Arc::clone(&db);
                let busy_seen = Arc::clone(&busy_seen);
                let start = Arc::clone(&start);
                thread::spawn(move || {
                    start.wait(); // all workers hammer simultaneously → forced contention
                    for _ in 0..ITERS {
                        loop {
                            match db.snapshot_read() {
                                Ok(view) => {
                                    assert!(
                                        db.open_read_txn_count() <= CAP,
                                        "over-cap observed while holding a snapshot"
                                    );
                                    let _ = view.node_count();
                                    drop(view);
                                    break;
                                }
                                Err(StorageError::Busy { .. }) => {
                                    busy_seen.fetch_add(1, Ordering::Relaxed);
                                    thread::yield_now();
                                }
                                Err(e) => panic!("unexpected acquisition error: {e}"),
                            }
                        }
                    }
                })
            })
            .collect();

        for w in workers {
            w.join().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        monitor.join().unwrap();

        assert!(
            max_seen.load(Ordering::Relaxed) <= CAP,
            "peak registry snapshot count exceeded cap"
        );
        assert!(
            max_seen.load(Ordering::Relaxed) >= 1,
            "monitor must have observed at least one open snapshot"
        );
        assert!(
            engine_max_seen.load(Ordering::Relaxed) >= 1,
            "monitor must have observed at least one engine snapshot"
        );
        assert!(
            busy_seen.load(Ordering::Relaxed) > 0,
            "the cap must be binding under forced contention (some acquisitions must be refused)"
        );
        assert_eq!(
            db.open_read_txn_count(),
            0,
            "no slot leaked after contention"
        );

        drop(db);
        owned.close().unwrap();
    }
}

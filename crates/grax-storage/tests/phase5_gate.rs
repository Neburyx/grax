mod phase5_gate {
    //! Phase 5 Slice 03 acceptance gate: the storage `Database` boundary is the only controlled
    //! entrance to the one shared write lane. These tests exercise the *controlled* write path
    //! (`begin_write_controlled`) plus real maintenance acquisitions and prove:
    //!
    //! - FIFO/no-barging across every writer source (foreground + maintenance), with a continued
    //!   maintenance batch re-entering at the tail (`write_gate_is_fifo_across_all_writer_sources`);
    //! - a cancelled queued writer fails typed `Cancelled`, releases its ticket + governor charge, and
    //!   never acquires or mutates later (`cancelled_gate_wait_never_acquires_later`);
    //! - a deadline that expires while queued fails typed `DeadlineExceeded` with the same
    //!   ticket/accounting release and never-acquires guarantee (`deadline_expires_while_waiting_for_gate`).
    //!
    //! Ordering is proven with database-level waiter counts, per-thread acquisition flags, and the
    //! observable effect of the maintenance commit — never with sleeps. A sleep appears only as an outer
    //! deadlock watchdog inside `wait_until`, never as proof that a ticket enqueued or that an order held.
    #![cfg(unix)]

    use grax_core::{CancellationToken, Deadline, LabelId, PropKeyId, Value};
    use grax_storage::{Database, FaultPlan, IndexReadProduct, StorageError, WriteLimits};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{mpsc, Arc, Condvar, Mutex};
    use std::time::{Duration, Instant};

    /// Fails the test (rather than hanging) if a queued gate waiter is not released within the watchdog
    /// window — used so a regression that strands the waiter surfaces as a timeout failure, not a hang.
    const WATCHDOG: Duration = Duration::from_secs(10);

    type Props = BTreeMap<PropKeyId, Value>;

    /// Phase R Slice 7g Story 8: a checked-cleanup, lease-protected owned database for gate tests
    /// that create exactly once with default limits and never reopen.
    fn owned_db(tag: &str) -> OwnedTemporaryDatabase<Database> {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
    }

    /// Yielding busy-wait with a generous deadlock failsafe. A passing test satisfies `cond` within
    /// milliseconds, so the *condition* is the proof of progress, never elapsed time; the deadline only
    /// prevents a hung test from blocking CI forever.
    fn wait_until(mut cond: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if cond() {
                return true;
            }
            std::thread::yield_now();
        }
        cond()
    }

    /// Seed a `(label, prop)` `Building` index over `n` encodable rows; return its `(index_id,
    /// generation)` and driving `job_id`. No scheduler runs, so the generation stays `Building` until a
    /// caller drives `run_index_job_segment` — a genuine maintenance-slot acquisition.
    fn seed_building_index(
        db: &Database,
        label: LabelId,
        prop: PropKeyId,
        n: u64,
    ) -> (u32, u32, grax_storage::IndexJobId) {
        for i in 0..n {
            let mut props = Props::new();
            props.insert(prop, Value::Int(i as i64));
            db.create_node(vec![label], props).unwrap();
        }
        let job_id = db.create_index(label, prop).unwrap();
        let (index_id, generation) = db
            .snapshot_read()
            .unwrap()
            .index_definition(label.get(), prop.get())
            .unwrap()
            .unwrap();
        (index_id.get(), generation.get(), job_id)
    }

    // ---- write_gate_is_fifo_across_all_writer_sources -----------------------------------------------

    /// FIFO across foreground + maintenance sources, no barging, and a continued maintenance batch
    /// re-entering at the tail — all proven deterministically.
    #[test]
    fn write_gate_is_fifo_across_all_writer_sources() {
        let owned = owned_db("fifo");
        let db = owned.handle();
        let label = LabelId(1);
        let prop = PropKeyId(1);
        // Enough rows that one bounded segment (batch_size 1) commits exactly one entry and more remain.
        let (index_id, generation, job_id) = seed_building_index(db, label, prop, 6);
        let entries = |db: &Database| {
            db.snapshot_read()
                .unwrap()
                .index_entry_count(index_id, generation)
                .unwrap()
        };
        assert_eq!(entries(db), 0, "no backfill has run yet");

        // ---- Scenario 1: acquisition order A, maintenance, B (and B, arriving last, cannot barge) ----
        // Hold the lane with a real write transaction so A/M/B must all queue.
        let held = db.begin_write().unwrap();

        let a_acquired = Arc::new(AtomicBool::new(false));
        let go_a = Arc::new(AtomicBool::new(false));
        let b_acquired = Arc::new(AtomicBool::new(false));
        // Entry count observed by B at the instant it acquires (while holding the permit).
        let b_saw_entries = Arc::new(Mutex::new(u64::MAX));

        // A: foreground; on acquire, announce and hold the permit until released, then commit.
        let a = {
            let db = db.clone();
            let a_acquired = a_acquired.clone();
            let go_a = go_a.clone();
            std::thread::spawn(move || {
                let token = CancellationToken::new();
                let w = db.begin_write_controlled(&token, None).unwrap();
                a_acquired.store(true, Ordering::Release);
                while !go_a.load(Ordering::Acquire) {
                    std::thread::yield_now();
                }
                w.commit().unwrap();
            })
        };
        assert!(
            wait_until(|| db.write_waiter_count() == 1),
            "A must be queued before we enqueue the maintenance op"
        );
        // Establish the exact per-waiter governor charge from this single queued waiter (the constant
        // itself is `pub(crate)` to grax-storage, unreachable from this external test), then verify EXACT
        // multiples below as more writers queue — not merely `> 0` (Slice 03 review: exact accounting).
        let per_waiter_bytes = db.write_waiter_reserved_bytes();
        assert!(
            per_waiter_bytes > 0,
            "a queued waiter must hold a nonzero charge"
        );

        // M: a real maintenance-slot acquisition (one bounded backfill segment).
        let m = {
            let db = db.clone();
            std::thread::spawn(move || {
                db.run_index_job_segment(job_id, 1).unwrap();
            })
        };
        assert!(
            wait_until(|| db.write_waiter_count() == 2),
            "the maintenance op must be queued behind A before we enqueue B"
        );
        assert_eq!(
            db.write_waiter_reserved_bytes(),
            2 * per_waiter_bytes,
            "exactly two queued waiters' charges, no more and no less"
        );

        // B: foreground, arriving last; on acquire, record the entry count it observes, then commit.
        let b = {
            let db = db.clone();
            let b_acquired = b_acquired.clone();
            let b_saw_entries = b_saw_entries.clone();
            std::thread::spawn(move || {
                let token = CancellationToken::new();
                let w = db.begin_write_controlled(&token, None).unwrap();
                *b_saw_entries.lock().unwrap() = w
                    .local_read()
                    .index_entry_count(index_id, generation)
                    .unwrap();
                b_acquired.store(true, Ordering::Release);
                w.commit().unwrap();
            })
        };
        assert!(
            wait_until(|| db.write_waiter_count() == 3),
            "all three writers (A, maintenance, B) must be queued in order"
        );
        assert_eq!(
            db.write_waiter_reserved_bytes(),
            3 * per_waiter_bytes,
            "exactly three queued waiters' charges, no more and no less"
        );

        // Release the held lane. A (front) acquires first and parks while holding the permit.
        drop(held);
        assert!(wait_until(|| a_acquired.load(Ordering::Acquire)));
        // While A holds, M and B are still queued and neither has run: no barging past the held permit.
        assert_eq!(db.write_waiter_count(), 2, "M and B remain queued behind A");
        assert_eq!(
            entries(db),
            0,
            "the maintenance segment has not committed yet"
        );
        assert!(!b_acquired.load(Ordering::Acquire));

        // Let A go. FIFO now dictates maintenance next, then B. B only acquires after maintenance
        // committed exactly one entry — which is exactly what B observes.
        go_a.store(true, Ordering::Release);
        assert!(
            wait_until(|| b_acquired.load(Ordering::Acquire)),
            "B must eventually acquire once A and the maintenance op complete"
        );
        assert_eq!(
        *b_saw_entries.lock().unwrap(),
        1,
        "B (last to arrive) acquired strictly after the maintenance segment committed its one entry \
         — proving order A, maintenance, B and that B did not barge ahead of the maintenance op"
    );

        a.join().unwrap();
        m.join().unwrap();
        b.join().unwrap();

        // ---- Scenario 2: a continued maintenance batch releases and reacquires at the FIFO tail ----
        // The maintenance driver runs two segments in a row; a foreground writer that queued before the
        // first segment finished must be served between the two segments (maintenance re-enters at the
        // tail, never holding the lane across batches).
        let before = entries(db);
        let held2 = db.begin_write().unwrap();

        // Drive two bounded segments back to back; each is its own gate acquisition + commit.
        let m2 = {
            let db = db.clone();
            std::thread::spawn(move || {
                db.run_index_job_segment(job_id, 1).unwrap(); // segment 1
                db.run_index_job_segment(job_id, 1).unwrap(); // segment 2 — must re-enter at the tail
            })
        };
        assert!(
            wait_until(|| db.write_waiter_count() == 1),
            "segment 1 must be queued"
        );

        let f_saw_entries = Arc::new(Mutex::new(u64::MAX));
        let f = {
            let db = db.clone();
            let f_saw_entries = f_saw_entries.clone();
            std::thread::spawn(move || {
                let token = CancellationToken::new();
                let w = db.begin_write_controlled(&token, None).unwrap();
                *f_saw_entries.lock().unwrap() = w
                    .local_read()
                    .index_entry_count(index_id, generation)
                    .unwrap();
                w.commit().unwrap();
            })
        };
        assert!(
            wait_until(|| db.write_waiter_count() == 2),
            "the foreground writer must be queued behind segment 1"
        );

        drop(held2);
        m2.join().unwrap();
        f.join().unwrap();

        assert_eq!(
        *f_saw_entries.lock().unwrap(),
        before + 1,
        "the foreground writer acquired after segment 1 (one new entry) but before segment 2 — the \
         continued maintenance batch reacquired at the FIFO tail, behind the already-queued writer"
    );
        assert_eq!(
            entries(db),
            before + 2,
            "both maintenance segments committed"
        );

        owned.close().unwrap();
    }

    // ---- cancelled_gate_wait_never_acquires_later ---------------------------------------------------

    /// A cancelled queued writer fails typed `Cancelled`, releases its ticket + governor charge exactly
    /// once while the original holder still owns the gate, and never acquires or mutates later. Covers a
    /// front ticket, a non-front ticket, an already-cancelled immediate attempt, and cancel racing grant.
    #[test]
    fn cancelled_gate_wait_never_acquires_later() {
        let owned = owned_db("cancel");
        let db = owned.handle();
        let nodes = |db: &Database| db.node_count().unwrap();

        // ---- already-cancelled immediate attempt fails even though the lane is free ----
        {
            let token = CancellationToken::new();
            token.cancel();
            let before = nodes(db);
            let err = db
                .begin_write_controlled(&token, None)
                .map(|_| ())
                .unwrap_err();
            assert!(
            matches!(err, StorageError::Cancelled),
            "an already-cancelled token must fail typed Cancelled even on a free lane, got {err:?}"
        );
            assert_eq!(nodes(db), before, "the refused attempt mutated nothing");
            assert_eq!(db.write_waiter_count(), 0);
            assert_eq!(db.write_waiter_reserved_bytes(), 0);
        }

        // ---- front ticket: the sole queued writer is cancelled ----
        {
            let held = db.begin_write().unwrap();
            let token = CancellationToken::new();
            let before = nodes(db);

            let c = {
                let db = db.clone();
                let token = token.clone();
                std::thread::spawn(move || match db.begin_write_controlled(&token, None) {
                    Ok(w) => {
                        // Must never happen: if it ever acquired, it would mutate — the test then fails
                        // on the node-count assertion below.
                        let _ = w.create_node(vec![], Props::new());
                        let _ = w.commit();
                        Err::<(), _>(StorageError::Busy {
                            reason: "cancelled waiter unexpectedly acquired".into(),
                        })
                    }
                    Err(e) => Err(e),
                })
            };

            assert!(
                wait_until(|| db.write_waiter_count() == 1 && db.write_waiter_reserved_bytes() > 0),
                "the controlled writer must be queued with a governor charge before we cancel"
            );
            token.cancel();

            let res = c.join().unwrap();
            assert!(
                matches!(res, Err(StorageError::Cancelled)),
                "a cancelled queued writer must return typed Cancelled, got {res:?}"
            );
            // Ticket + reservation released exactly once, while the ORIGINAL holder still owns the gate.
            assert_eq!(db.write_waiter_count(), 0, "the cancelled ticket is gone");
            assert_eq!(
                db.write_waiter_reserved_bytes(),
                0,
                "the waiter governor charge is released"
            );
            assert_eq!(nodes(db), before, "the cancelled writer mutated nothing");

            drop(held); // release the gate; the cancelled caller already returned, so it never acquires
            assert_eq!(nodes(db), before, "still no mutation after the lane frees");
            // The lane is usable by a fresh writer.
            db.create_node(vec![], Props::new()).unwrap();
            assert_eq!(nodes(db), before + 1);
        }

        // ---- non-front ticket: cancel a writer queued behind a healthy one ----
        {
            let held = db.begin_write().unwrap();
            let a_done = Arc::new(AtomicBool::new(false));
            let before = nodes(db);

            // A: healthy foreground writer, front of the queue.
            let a = {
                let db = db.clone();
                let a_done = a_done.clone();
                std::thread::spawn(move || {
                    let token = CancellationToken::new();
                    let w = db.begin_write_controlled(&token, None).unwrap();
                    w.create_node(vec![], Props::new()).unwrap();
                    w.commit().unwrap();
                    a_done.store(true, Ordering::Release);
                })
            };
            assert!(wait_until(|| db.write_waiter_count() == 1));

            // C: cancellable writer queued BEHIND A (non-front).
            let ctoken = CancellationToken::new();
            let c = {
                let db = db.clone();
                let ctoken = ctoken.clone();
                std::thread::spawn(move || db.begin_write_controlled(&ctoken, None).map(|_| ()))
            };
            assert!(wait_until(|| db.write_waiter_count() == 2));

            // Cancel the non-front ticket; it must leave the queue without ever acquiring.
            ctoken.cancel();
            let res = c.join().unwrap();
            assert!(
                matches!(res, Err(StorageError::Cancelled)),
                "the non-front cancelled ticket must return Cancelled, got {res:?}"
            );
            assert!(
                wait_until(|| db.write_waiter_count() == 1),
                "only A remains queued after the non-front cancel"
            );

            // A is unaffected: release the lane and it commits.
            drop(held);
            a.join().unwrap();
            assert!(a_done.load(Ordering::Acquire));
            assert_eq!(nodes(db), before + 1, "A committed; C did not");
        }

        // ---- cancellation vs. grant: deterministic linearization with an explicit acquisition event ----
        // Both linearizations are forced deterministically (no timing race), and each thread records the
        // moment the GATE hands it a permit (`gate_granted`) independently of the later commit outcome — so
        // a broken gate that grants an already-cancelled ticket is caught here, not masked by the
        // pre-commit check turning it into "no mutation".

        // Scenario X — cancel linearizes strictly BEFORE the grant opportunity. The ticket is cancelled
        // while queued behind a held lane, then the lane frees. A correct gate returns Cancelled and never
        // grants; a gate with inverted precedence would hand the cancelled front ticket a permit, tripping
        // the `gate_granted` assertion.
        {
            let before = nodes(db);
            let held = db.begin_write().unwrap();
            let token = CancellationToken::new();
            let gate_granted = Arc::new(AtomicBool::new(false));
            let c = {
                let db = db.clone();
                let token = token.clone();
                let gate_granted = gate_granted.clone();
                std::thread::spawn(move || -> Result<(), StorageError> {
                    match db.begin_write_controlled(&token, None) {
                        Ok(w) => {
                            gate_granted.store(true, Ordering::Release); // the GATE granted a permit
                            let _ = w.commit();
                            Ok(())
                        }
                        Err(e) => Err(e),
                    }
                })
            };
            assert!(wait_until(|| db.write_waiter_count() == 1));
            token.cancel(); // cancel strictly before the lane can free
            drop(held);
            let res = c.join().unwrap();
            assert!(
                matches!(res, Err(StorageError::Cancelled)),
                "cancel-before-grant must return Cancelled, got {res:?}"
            );
            assert!(
                !gate_granted.load(Ordering::Acquire),
                "the gate must NOT grant a permit to a ticket cancelled while it was queued"
            );
            assert_eq!(nodes(db), before, "the cancelled writer mutated nothing");
            assert_eq!(db.write_waiter_count(), 0);
            assert_eq!(db.write_waiter_reserved_bytes(), 0);
        }

        // Scenario Y — grant linearizes strictly BEFORE cancel, via the queued wait path. The writer
        // acquires (gate_granted), parks, is cancelled while holding the permit, then commits: the grant
        // was valid and the pre-commit boundary rejects the commit with no mutation.
        {
            let before = nodes(db);
            let held = db.begin_write().unwrap();
            let token = CancellationToken::new();
            let gate_granted = Arc::new(AtomicBool::new(false));
            let go_commit = Arc::new(AtomicBool::new(false));
            let c = {
                let db = db.clone();
                let token = token.clone();
                let gate_granted = gate_granted.clone();
                let go_commit = go_commit.clone();
                std::thread::spawn(move || -> Result<(), StorageError> {
                    let w = db.begin_write_controlled(&token, None)?; // queues, then is granted on release
                    gate_granted.store(true, Ordering::Release);
                    w.create_node(vec![], Props::new())?; // staged; only commit() checks the boundary
                    while !go_commit.load(Ordering::Acquire) {
                        std::thread::yield_now();
                    }
                    w.commit().map(|_| ())
                })
            };
            assert!(wait_until(|| db.write_waiter_count() == 1));
            drop(held); // the queued writer is granted (grant linearizes first)
            assert!(
                wait_until(|| gate_granted.load(Ordering::Acquire)),
                "the writer must be granted the permit before we cancel"
            );
            token.cancel(); // cancel strictly AFTER the grant, before commit
            go_commit.store(true, Ordering::Release);
            let res = c.join().unwrap();
            assert!(
            matches!(res, Err(StorageError::Cancelled)),
            "a post-grant cancellation must be rejected at the pre-commit boundary, got {res:?}"
        );
            assert!(
                gate_granted.load(Ordering::Acquire),
                "the gate legitimately granted the permit (grant linearized first)"
            );
            assert_eq!(
                nodes(db),
                before,
                "the pre-commit-rejected write mutated nothing"
            );
            assert_eq!(db.write_waiter_count(), 0);
            assert_eq!(db.write_waiter_reserved_bytes(), 0);
        }

        owned.close().unwrap();
    }

    // ---- deadline_expires_while_waiting_for_gate ----------------------------------------------------

    /// A future monotonic deadline that expires while the writer is queued fails typed `DeadlineExceeded`
    /// with ticket + accounting release, never acquires, and never mutates. An already-expired deadline
    /// fails immediately even on a free lane.
    #[test]
    fn deadline_expires_while_waiting_for_gate() {
        let owned = owned_db("deadline");
        let db = owned.handle();
        let nodes = |db: &Database| db.node_count().unwrap();

        // ---- already-expired deadline fails immediately on a free lane ----
        {
            let token = CancellationToken::new();
            let past = Deadline::at_instant(Instant::now() - Duration::from_millis(1));
            let before = nodes(db);
            let err = db
                .begin_write_controlled(&token, Some(past))
                .map(|_| ())
                .unwrap_err();
            assert!(
            matches!(err, StorageError::DeadlineExceeded),
            "an already-expired deadline must fail typed DeadlineExceeded on a free lane, got {err:?}"
        );
            assert_eq!(nodes(db), before);
            assert_eq!(db.write_waiter_count(), 0);
            assert_eq!(db.write_waiter_reserved_bytes(), 0);
        }

        // ---- a future deadline that expires while queued ----
        //
        // Enqueue must provably precede expiry. Integration tests cannot reach the crate-private
        // `#[cfg(test)]` forced-expiry seam (that deterministic proof lives in the gate unit test
        // `queued_waiter_charge_released_exactly_on_deadline_exceeded`), so here we establish the ordering
        // by OBSERVATION rather than by racing a wall-clock timer against thread scheduling: observing
        // `write_waiter_count() == 1` at all proves the writer passed its initial deadline check and is
        // genuinely queued (enqueue-before-expiry). In the overwhelmingly common case the writer enqueues
        // in microseconds and the first attempt succeeds; only a pathological scheduling stall (the writer
        // not run for its whole deadline, so it fails at its initial check before ever queuing) triggers a
        // retry with a larger deadline. This never fails for the "wrong reason" (a lost enqueue race) — a
        // genuine bug instead fails every attempt's typed-outcome / no-mutation / accounting assertions.
        {
            let held = db.begin_write().unwrap(); // hold the lane so every attempt's writer must queue
            let before = nodes(db);

            let mut proved_queued_expiry = false;
            for attempt in 0..6u32 {
                let deadline = Deadline::after(Duration::from_millis(100) * (1 << attempt));
                let saw_queued = Arc::new(AtomicBool::new(false));

                let d = {
                    let db = db.clone();
                    let token = CancellationToken::new();
                    std::thread::spawn(move || {
                        db.begin_write_controlled(&token, Some(deadline))
                            .map(|_| ())
                    })
                };

                // Wait until we either observe the writer queued (records the ordering proof) or it has
                // already returned (deadline lost the enqueue race under a stall) — never a fixed sleep.
                {
                    let saw = saw_queued.clone();
                    wait_until(|| {
                        if db.write_waiter_count() == 1 && db.write_waiter_reserved_bytes() > 0 {
                            saw.store(true, Ordering::Release);
                            true
                        } else {
                            d.is_finished()
                        }
                    });
                }

                // If queued, `join()` blocks exactly until the deadline fires (the lane is still held, so
                // nothing else can end the acquisition); if it lost the race, `join()` returns at once.
                let res = d.join().unwrap();
                assert!(
                matches!(res, Err(StorageError::DeadlineExceeded)),
                "a deadline-bounded writer past its deadline must return DeadlineExceeded, got {res:?}"
            );
                assert_eq!(
                    nodes(db),
                    before,
                    "a deadline-rejected write mutates nothing"
                );

                if saw_queued.load(Ordering::Acquire) {
                    // Enqueue-before-expiry PROVEN (count == 1 observed while the lane was held). The ticket
                    // and its charge were released as part of the same locked transition, while `held` still
                    // owns the lane.
                    assert_eq!(
                    db.write_waiter_count(),
                    0,
                    "the expired ticket is removed while the original holder still owns the gate"
                );
                    assert_eq!(
                        db.write_waiter_reserved_bytes(),
                        0,
                        "the waiter governor charge is released on deadline expiry"
                    );
                    proved_queued_expiry = true;
                    break;
                }
                // Otherwise a transient stall meant the deadline expired before the writer could enqueue;
                // its outcome and no-mutation still held above — retry with a larger deadline.
            }
            assert!(
            proved_queued_expiry,
            "never observed the deadline-bounded writer enqueued while its deadline was live (after retries)"
        );

            drop(held);
            assert_eq!(nodes(db), before, "still no mutation after the lane frees");
            db.create_node(vec![], Props::new()).unwrap();
            assert_eq!(nodes(db), before + 1, "the lane remains usable");
        }

        owned.close().unwrap();
    }

    // ---- capacity: exactly max_write_waiters foreground + one maintenance may queue -----------------

    /// With `max_write_waiters == 2`: exactly two foreground tickets plus one maintenance ticket may
    /// queue; a third foreground or a second maintenance receives the typed capacity error `Busy`.
    #[test]
    fn capacity_bounds_foreground_and_maintenance_then_busy() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("capacity").unwrap());
        let limits = WriteLimits {
            max_write_waiters: 2,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();
        let label = LabelId(1);
        let prop = PropKeyId(1);
        let (_index_id, _generation, job_id) = seed_building_index(db, label, prop, 4);

        // Hold the lane so every subsequent writer must queue.
        let held = db.begin_write().unwrap();

        // Two foreground writers fill the foreground waiter cap.
        let mut fg = Vec::new();
        for _ in 0..2 {
            let db = db.clone();
            fg.push(std::thread::spawn(move || {
                let token = CancellationToken::new();
                match db.begin_write_controlled(&token, None) {
                    Ok(w) => w.commit().map(|_| ()),
                    Err(e) => Err(e),
                }
            }));
        }
        assert!(wait_until(|| db.write_waiter_count() == 2));

        // A third foreground writer is refused immediately with the typed capacity error.
        let token = CancellationToken::new();
        let busy_fg = db
            .begin_write_controlled(&token, None)
            .map(|_| ())
            .unwrap_err();
        assert!(
            matches!(busy_fg, StorageError::Busy { .. }),
            "a foreground writer past the cap must get typed Busy, got {busy_fg:?}"
        );

        // The reserved maintenance slot is still available even though foreground capacity is full.
        let m = {
            let db = db.clone();
            std::thread::spawn(move || db.run_index_job_segment(job_id, 1).map(|_| ()))
        };
        assert!(wait_until(|| db.write_waiter_count() == 3));

        // A second maintenance request is refused immediately (does not create another reserved waiter).
        let busy_m = db.run_index_job_segment(job_id, 1).unwrap_err();
        assert!(
            matches!(busy_m, StorageError::Busy { .. }),
            "a second maintenance writer must get typed Busy, got {busy_m:?}"
        );
        assert_eq!(
            db.write_waiter_count(),
            3,
            "the refused writers created no extra queued waiters"
        );

        drop(held);
        for h in fg {
            h.join().unwrap().unwrap();
        }
        m.join().unwrap().unwrap();

        owned.close().unwrap();
    }

    // ---- cancellation during an in-flight durable commit does not change the outcome ---------------

    /// Cancellation triggered after durable commit has begun does not interrupt it or turn a definitive
    /// success into `Cancelled`: the pre-commit boundary check already passed, so the commit runs to
    /// completion and the write lands. Uses the neutral `FaultPlan` blocked-commit barrier -- a
    /// deterministic seam to observe "durable commit has begun" without timing guesses -- not a timing
    /// guess.
    #[test]
    fn cancel_after_commit_begins_does_not_change_outcome() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("cancel-mid-commit").unwrap(),
        );
        let plan = FaultPlan::new();
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_fault_plan_for_test(path, plan.clone())
        })
        .unwrap();
        let db = owned.handle();
        let base = db.node_count().unwrap();

        let token = CancellationToken::new();
        let ready = Arc::new(AtomicBool::new(false));
        let go = Arc::new(AtomicBool::new(false));

        // Panic-safe cleanup: release the barrier on any unwind so a failed assertion between arm
        // and the explicit release below can never strand the writer thread.
        struct ReleaseBarrierOnDrop(FaultPlan);
        impl Drop for ReleaseBarrierOnDrop {
            fn drop(&mut self) {
                self.0.release_blocked_commit();
            }
        }
        let _release_barrier = ReleaseBarrierOnDrop(plan.clone());

        let t = {
            let db = db.clone();
            let token = token.clone();
            let ready = ready.clone();
            let go = go.clone();
            std::thread::spawn(move || -> Result<u64, StorageError> {
                let w = db.begin_write_controlled(&token, None).unwrap();
                w.create_node(vec![], Props::new()).unwrap(); // staged in memory, no commit write yet
                ready.store(true, Ordering::Release); // begin_write + create_node ran with the barrier disarmed
                while !go.load(Ordering::Acquire) {
                    std::thread::yield_now();
                }
                w.commit() // pre-commit check passes (token not yet cancelled); commit blocks at the barrier
            })
        };

        // Arm the barrier only once the staged mutation is in place, so only the commit itself blocks.
        assert!(wait_until(|| ready.load(Ordering::Acquire)));
        plan.arm_blocked_commit();
        go.store(true, Ordering::Release);

        // The commit reaches the barrier (durable commit has begun) — now cancel.
        assert!(
            wait_until(|| plan.blocked_commit_arrivals() >= 1),
            "the commit must reach a backend write before we cancel"
        );
        token.cancel();
        // Let the in-flight commit finish.
        plan.release_blocked_commit();

        let seq = t
            .join()
            .unwrap()
            .expect("a durable commit already in flight must not be turned into Cancelled");
        assert!(seq >= 1);
        assert_eq!(
            db.node_count().unwrap(),
            base + 1,
            "the write landed despite cancellation racing the in-flight commit"
        );

        owned.close().unwrap();
    }

    // ---- a blocking user listener cannot stall the queued gate waiter's cancellation ----------------

    /// Slice 03 review: the critical gate wake must not execute behind arbitrary user code. Register a
    /// user listener on the token that blocks indefinitely, queue a controlled writer using that same
    /// token, then cancel. The queued writer must return `Cancelled` (its engine waker fires first,
    /// independently) *while the blocking listener is still held* — proving a hanging listener cannot
    /// stall or swallow the gate wake.
    #[test]
    fn blocking_listener_does_not_stall_queued_writer_cancellation() {
        let owned = owned_db("blocking-listener");
        let db = owned.handle();
        let before = db.node_count().unwrap();

        let token = CancellationToken::new();
        // A user callback that blocks until we explicitly release it.
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let r = release.clone();
        let _blocking = token.register(move || {
            let (m, cv) = &*r;
            let mut released = m.lock().unwrap();
            while !*released {
                released = cv.wait(released).unwrap();
            }
        });

        // Hold the lane so the controlled writer must queue. It reports its result over a channel so the
        // main thread can WATCHDOG the wait — a regression that strands it fails with a timeout, not a hang.
        let held = db.begin_write().unwrap();
        let (tx, rx) = mpsc::channel();
        let c = {
            let db = db.clone();
            let token = token.clone();
            std::thread::spawn(move || {
                let _ = tx.send(db.begin_write_controlled(&token, None).map(|_| ()));
            })
        };
        assert!(
            wait_until(|| db.write_waiter_count() == 1),
            "the controlled writer must be queued before we cancel"
        );

        // Cancel on a separate thread: it fires the writer's engine waker first, then blocks inside the
        // user callback (which never returns until we release it).
        let canceller = {
            let token = token.clone();
            std::thread::spawn(move || token.cancel())
        };

        // The queued writer must return Cancelled even though the blocking listener is still held and the
        // canceller thread is still stuck inside it. Under regression this fails at WATCHDOG, never hangs.
        let res = rx
            .recv_timeout(WATCHDOG)
            .expect("the queued writer must be cancelled before the blocking listener is released");
        assert!(
            matches!(res, Err(StorageError::Cancelled)),
            "the queued writer must return Cancelled, got {res:?}"
        );
        assert_eq!(db.write_waiter_count(), 0, "its ticket left the queue");
        assert_eq!(
            db.write_waiter_reserved_bytes(),
            0,
            "its charge was released"
        );
        assert_eq!(db.node_count().unwrap(), before, "it never mutated");

        // Now release the blocking listener so the canceller thread can finish.
        {
            let (m, cv) = &*release;
            *m.lock().unwrap() = true;
            cv.notify_all();
        }
        canceller.join().unwrap();
        c.join().unwrap();

        drop(held);
        owned.close().unwrap();
    }

    // ---- a callback's captured destructor cannot stall/poison a concurrent cancel of a gate waiter ----

    /// A captured value whose `Drop` blocks until released, recording when it has entered `drop`.
    struct BlockingDrop {
        release: Arc<(Mutex<bool>, Condvar)>,
        entered: Arc<AtomicBool>,
    }
    impl Drop for BlockingDrop {
        fn drop(&mut self) {
            self.entered.store(true, Ordering::Release);
            let (m, cv) = &*self.release;
            let mut released = m.lock().unwrap();
            while !*released {
                released = cv.wait(released).unwrap();
            }
        }
    }

    /// Slice 03 review (P1 teardown): dropping a user-callback subscription runs the callback's captured
    /// destructors. If that happened under the token's registry lock, a BLOCKING destructor would stall a
    /// concurrent `cancel()` before it wakes engine waiters, stranding a queued gate writer. Deregistration
    /// now drops the removed callback outside the lock, so cancel still wakes the writer.
    #[test]
    fn queued_writer_survives_blocking_callback_destructor() {
        let owned = owned_db("blocking-dtor");
        let db = owned.handle();
        let before = db.node_count().unwrap();
        let token = CancellationToken::new();

        // A user callback capturing a value whose Drop blocks until released.
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let entered = Arc::new(AtomicBool::new(false));
        let bd = BlockingDrop {
            release: release.clone(),
            entered: entered.clone(),
        };
        let cb_sub = token.register(move || {
            let _keep = &bd; // capture bd by move; dropping the callback drops bd (blocking)
        });

        // Queue a controlled gate writer (engine waker on the same token), reporting over a channel.
        let held = db.begin_write().unwrap();
        let (tx, rx) = mpsc::channel();
        let c = {
            let db = db.clone();
            let token = token.clone();
            std::thread::spawn(move || {
                let _ = tx.send(db.begin_write_controlled(&token, None).map(|_| ()));
            })
        };
        assert!(wait_until(|| db.write_waiter_count() == 1));

        // Drop the callback subscription on another thread: its captured BlockingDrop now blocks in `drop`.
        let dropper = std::thread::spawn(move || drop(cb_sub));
        assert!(
            wait_until(|| entered.load(Ordering::Acquire)),
            "the blocking captured destructor must be in flight before we cancel"
        );

        // Cancel concurrently: it must reach the engine-waker loop despite the in-flight blocking
        // destructor, and wake the queued writer (watchdog, not a hang).
        let canceller = {
            let token = token.clone();
            std::thread::spawn(move || token.cancel())
        };
        let res = rx
            .recv_timeout(WATCHDOG)
            .expect("cancel must wake the gate writer despite a blocking callback destructor");
        assert!(matches!(res, Err(StorageError::Cancelled)), "got {res:?}");
        assert_eq!(db.node_count().unwrap(), before, "the writer never mutated");

        // Release the blocking destructor so the dropper/canceller threads finish.
        {
            let (m, cv) = &*release;
            *m.lock().unwrap() = true;
            cv.notify_all();
        }
        dropper.join().unwrap();
        canceller.join().unwrap();
        c.join().unwrap();
        drop(held);
        owned.close().unwrap();
    }

    /// A captured value whose `Drop` panics.
    struct PanickingDrop;
    impl Drop for PanickingDrop {
        fn drop(&mut self) {
            panic!("panicking captured destructor");
        }
    }

    /// Slice 03 review (P1 teardown): a PANICKING captured destructor must not poison the registry mutex
    /// and abort a concurrent `cancel()` before it wakes engine waiters. Deregistration drops the removed
    /// callback outside the lock, so the panic never touches the registry mutex and cancel still wakes the
    /// queued gate writer.
    #[test]
    fn queued_writer_survives_panicking_callback_destructor() {
        let owned = owned_db("panicking-dtor");
        let db = owned.handle();
        let before = db.node_count().unwrap();
        let token = CancellationToken::new();

        // Capture a PanickingDrop value by move, so dropping the CALLBACK (not invoking it) drops it and
        // panics. Invoking the body only borrows it, so the panic is a teardown panic, not an invocation.
        let pd = PanickingDrop;
        let cb_sub = token.register(move || {
            let _keep = &pd;
        });

        // Queue a controlled gate writer (engine waker on the same token), reporting over a channel.
        let held = db.begin_write().unwrap();
        let (tx, rx) = mpsc::channel();
        let c = {
            let db = db.clone();
            let token = token.clone();
            std::thread::spawn(move || {
                let _ = tx.send(db.begin_write_controlled(&token, None).map(|_| ()));
            })
        };
        assert!(wait_until(|| db.write_waiter_count() == 1));

        // Drop the subscription on another thread: its captured destructor panics. With the fix the panic
        // happens OUTSIDE the registry lock, so the registry mutex is not poisoned. Join it first (it is
        // the sole owner of the callback, so it deterministically runs the panicking drop) — a panic under
        // the lock (the regression) would instead poison the mutex.
        let dropper = std::thread::spawn(move || drop(cb_sub));
        assert!(
            dropper.join().is_err(),
            "the panicking captured destructor must unwind the dropping thread"
        );

        // The registry survived (not poisoned): cancel now wakes the queued writer. Under the regression
        // the poisoned mutex would make cancel panic before waking, and this recv would time out and fail.
        let canceller = {
            let token = token.clone();
            std::thread::spawn(move || token.cancel())
        };
        let res = rx.recv_timeout(WATCHDOG).expect(
            "cancel must wake the gate writer; the registry must not be poisoned by the panic",
        );
        assert!(matches!(res, Err(StorageError::Cancelled)), "got {res:?}");
        assert_eq!(db.node_count().unwrap(), before, "the writer never mutated");

        canceller.join().unwrap();
        c.join().unwrap();
        drop(held);
        owned.close().unwrap();
    }
}

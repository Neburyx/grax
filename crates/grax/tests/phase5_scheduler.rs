mod phase5_scheduler {
    //! Phase 5 Slice 02 acceptance tests — one facade-owned index scheduler with wake + shutdown.
    //!
    //! Black-box against the `grax::Database` facade (the first test is explicitly about the facade, so
    //! it cannot live in `grax-storage` without a dev-dep cycle; focused storage-scheduler tests stay in
    //! `grax-storage/tests/index_scheduler.rs`). Proofs use state counters / barriers, never sleeps.
    #![forbid(unsafe_code)]

    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use grax::{Database, SchedulerConfig, SchedulerState};
    use grax_core::{LabelId, PropKeyId};
    use grax_storage::{
        Database as StorageDatabase, IndexReadProduct, IndexScheduler, StorageError,
    };
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    /// Busy-wait (yielding, never sleeping) until `cond` holds; returns false if it never does within a
    /// generous failsafe deadline. The deadline is only a deadlock guard — a passing test satisfies
    /// `cond` in milliseconds; correctness is the *condition*, not any elapsed time.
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

    /// A config with a deliberately huge periodic fallback, so only a wake (not the poll) can advance the
    /// scheduler within the test's failsafe window — used to prove wake wiring, not poll fallback.
    fn long_fallback_config() -> SchedulerConfig {
        SchedulerConfig {
            batch_size: 512,
            poll_interval: Duration::from_secs(3600),
            base_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_secs(1),
        }
    }

    fn index_is_online(db: &Database, label: u32, prop: u32) -> bool {
        let view = db.storage().snapshot_read().unwrap();
        match view.index_definition(label, prop).unwrap() {
            Some((id, gen)) => matches!(
                view.index_catalog(id.get(), gen.get())
                    .unwrap()
                    .map(|r| r.state),
                Some(grax_storage::IndexState::Online)
            ),
            None => false,
        }
    }

    // ============================================================================================
    // 1. The facade starts exactly one scheduler; clones share it; a low-level second start is refused.
    // ============================================================================================
    #[test]
    fn database_facade_starts_exactly_one_scheduler() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("one").unwrap());
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_scheduler_config(path, long_fallback_config())
        })
        .unwrap();
        let db = owned.handle();
        assert_eq!(db.scheduler_state(), SchedulerState::Running);
        let id = db.scheduler_id();

        // Cloning shares the exact same scheduler identity — no new worker.
        let clone = db.clone();
        assert_eq!(
            clone.scheduler_id(),
            id,
            "a facade clone shares the one scheduler"
        );

        // Concurrent clone/drop churn preserves the single identity and keeps the worker running.
        std::thread::scope(|s| {
            for _ in 0..8 {
                let d = db.clone();
                s.spawn(move || {
                    for _ in 0..50 {
                        let c = d.clone();
                        assert_eq!(c.scheduler_id(), id);
                        drop(c);
                    }
                });
            }
        });
        assert_eq!(db.scheduler_state(), SchedulerState::Running);

        // Dropping the original handle must NOT stop the worker while a clone still exists.
        drop(owned);
        assert_eq!(clone.scheduler_state(), SchedulerState::Running);
        assert_eq!(clone.scheduler_id(), id);

        // A low-level attempt to start a *second* scheduler for the same live backend is refused with the
        // stable singleton error, without transiently creating a worker or reservation (the claim is
        // taken before any spawn/reservation).
        let low_level = IndexScheduler::spawn(Arc::new(clone.storage().clone())).err();
        assert!(
            matches!(low_level, Some(StorageError::SchedulerAlreadyRunning)),
            "a second scheduler for a live backend must be refused, got {low_level:?}"
        );
        assert_eq!(
            clone.scheduler_id(),
            id,
            "the refused start did not replace the worker"
        );

        // Dropping the final facade owner cleanly stops and joins the one worker.
        drop(clone);

        // A later facade open claims the backend and starts exactly one *fresh* worker (new identity).
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(reopened.scheduler_state(), SchedulerState::Running);
        assert_ne!(
            reopened.scheduler_id(),
            id,
            "reopen starts a fresh scheduler"
        );
        reopened_owned.close().unwrap();
    }

    // ============================================================================================
    // 2. A committed DDL registration wakes the sleeping scheduler; a failed one does not.
    // ============================================================================================
    #[test]
    fn committed_registration_wakes_sleeping_scheduler() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("wake").unwrap());
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_scheduler_config(path, long_fallback_config())
        })
        .unwrap();
        let db = owned.handle();

        // Deterministically observe the worker parked in its idle wait (nothing due) — not via a sleep,
        // but by waiting for the idle-wait epoch counter to advance.
        assert!(
            wait_until(|| db.scheduler_idle_waits() >= 1),
            "the worker must reach its idle wait before registration"
        );

        // A committed registration publishes exactly one post-commit wake (commit completes first — the
        // wake is emitted by create_index only after commit() returns Ok).
        let wakes_before = db.post_commit_wake_count();
        db.create_index(LabelId(0), PropKeyId(0)).unwrap();
        assert_eq!(
            db.post_commit_wake_count(),
            wakes_before + 1,
            "a successful commit publishes exactly one post-commit wake"
        );

        // The wake advances the sleeping scheduler: the backfill reaches Online well before the 1h poll
        // fallback could fire (this would hang until the failsafe if the wake had not worked).
        assert!(
            wait_until(|| index_is_online(db, 0, 0)),
            "the woken scheduler must drive the backfill to Online before the long fallback"
        );

        // A failed duplicate registration does NOT publish a wake (no commit happened).
        let wakes_after = db.post_commit_wake_count();
        let dup = db.create_index(LabelId(0), PropKeyId(0));
        assert!(dup.is_err(), "duplicate CREATE INDEX must error");
        assert_eq!(
            db.post_commit_wake_count(),
            wakes_after,
            "a failed registration must not publish a wake"
        );

        owned.close().unwrap();
    }

    /// Durable startup discovery: work persisted through the low-level storage API (no scheduler, no
    /// notification) is picked up by a later facade's startup scan and driven to completion.
    #[test]
    fn startup_scan_processes_persisted_work_without_notification() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("startup").unwrap());
        {
            // Register a Building index through a raw storage handle that has NO scheduler running, so
            // it persists un-backfilled and no wake is delivered to anyone.
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| StorageDatabase::create(path))
                    .unwrap();
            let storage = owned.handle();
            storage.create_index(LabelId(0), PropKeyId(0)).unwrap();
        }
        // Opening a facade starts a scheduler whose immediate startup scan finds the persisted work.
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_scheduler_config(path, long_fallback_config())
        })
        .unwrap();
        let db = owned.handle();
        assert!(
            wait_until(|| index_is_online(db, 0, 0)),
            "startup durable discovery must process already-persisted work with no notification"
        );
        owned.close().unwrap();
    }

    // ============================================================================================
    // 3. Shutdown joins cleanly with no pending work; state moves monotonically; nothing leaks.
    // ============================================================================================
    #[test]
    fn scheduler_shutdown_joins_without_pending_work() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("shutdown").unwrap());
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_scheduler_config(path, long_fallback_config())
        })
        .unwrap();
        let db = owned.handle();

        // Deterministically observe the wait state (no pending jobs).
        assert!(wait_until(|| db.scheduler_idle_waits() >= 1));
        assert_eq!(db.scheduler_state(), SchedulerState::Running);

        // begin_shutdown is non-blocking, idempotent, and wakes the long wait immediately.
        db.begin_shutdown();
        db.begin_shutdown(); // idempotent
        assert!(matches!(
            db.scheduler_state(),
            SchedulerState::ShutdownRequested | SchedulerState::Stopped
        ));

        // join is idempotent and reports clean termination (no swallowed panic).
        db.join().expect("clean shutdown");
        db.join().expect("join is idempotent");
        assert_eq!(db.scheduler_state(), SchedulerState::Stopped);

        // A normal storage write still works after shutdown, and a fresh scheduler can start on reopen.
        db.storage()
            .create_node(vec![], Default::default())
            .unwrap();
        drop(owned);

        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(reopened.scheduler_state(), SchedulerState::Running);
        reopened_owned.close().unwrap();
    }

    /// `CancelWaker::wait(Some(Duration::MAX))` must neither panic (an unchecked `Instant + Duration`
    /// add would overflow on this pathological input) nor spuriously time out — `Deadline::after`
    /// saturates instead. Two independent parts prove this: part 1 calls `Deadline::after` directly and
    /// unconditionally, with no threading at all, so it alone proves the saturation arithmetic is safe
    /// on every run, regardless of what any other code does; part 2 separately proves
    /// `CancelWaker::wait(Some(Duration::MAX))` still correctly plumbs a real wake through to
    /// `WaitOutcome::Woken`, using a barrier (to establish that the waiter thread exists before the
    /// main thread wakes it — NOT to establish that the waiter has already entered `wait`'s parked
    /// branch, which no barrier can guarantee) and our own bounded controlling timeout (a deadlock
    /// guard on the test itself, distinct from the `Duration::MAX` passed into `wait`) rather than an
    /// unbounded join.
    #[test]
    fn cancel_waker_wait_with_duration_max_is_overflow_safe_and_wakes_cleanly() {
        use std::sync::mpsc;
        use std::sync::Barrier;

        use grax_core::{CancelWaker, Deadline, WaitOutcome};

        // Part 1 (deterministic, no threading): `wait`'s own timed branch delegates ALL deadline
        // arithmetic to `Deadline::after` before it ever parks — so directly proving `Deadline::after`
        // saturates on `Duration::MAX`, rather than panicking on an unchecked `Instant + Duration`
        // overflow, is what actually exercises the risky arithmetic unconditionally, every run. (Round
        // 1 review finding: a threaded wait()+wake() proof alone cannot guarantee this, since a wake
        // delivered before the waiter parks takes `wait`'s pre-fired fast path at the top of the
        // function and returns `Woken` without ever calling `Deadline::after` — see part 2's own
        // narrowed claim below.)
        let saturated = Deadline::after(Duration::MAX);
        assert!(
            !saturated.is_expired(),
            "a saturated (overflowed) deadline must never expire"
        );
        assert!(
            saturated.remaining().is_none(),
            "a saturated deadline reports no remaining duration (an unbounded wait), not a huge one"
        );
        assert!(
            saturated.instant().is_none(),
            "the underlying instant is None exactly when checked_add(Duration::MAX) overflowed"
        );

        // Part 2 (threaded, end-to-end): `CancelWaker::wait(Some(Duration::MAX))` still correctly
        // plumbs a real wake through to `WaitOutcome::Woken`. Nothing here establishes which branch of
        // `wait` actually runs on a given execution — a wake delivered before the waiter parks takes
        // the pre-fired fast path at the top of the function (a legitimate, documented behavior), while
        // a wake delivered after parking takes the condvar-wait branch instead; the barrier only
        // guarantees the waiter thread exists before `wake()` is called, not which of those two orderings
        // occurs. That ambiguity is fine: this part's only job is to prove wake delivery and the
        // `WaitOutcome` mapping are correct under either ordering, and part 1 above already covers the
        // one thing that must hold unconditionally (the saturating-deadline arithmetic never panics),
        // independently of whatever this part does.
        let waker = CancelWaker::new();
        let barrier = Arc::new(Barrier::new(2));
        let (tx, rx) = mpsc::channel();

        let waiter_waker = waker.clone();
        let waiter_barrier = Arc::clone(&barrier);
        let handle = std::thread::spawn(move || {
            waiter_barrier.wait();
            let outcome = waiter_waker.wait(Some(Duration::MAX));
            tx.send(outcome).expect("main thread still receiving");
        });

        barrier.wait();
        waker.wake();

        let outcome = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("wait(Some(Duration::MAX)) must return promptly after a real wake, not hang");
        assert_eq!(
            outcome,
            WaitOutcome::Woken,
            "a delivered wake must be observed as Woken, never TimedOut, even with a Duration::MAX \
             timeout"
        );

        handle.join().expect("waiter thread must not panic");
    }
}

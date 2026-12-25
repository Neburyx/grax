//! Phase 3 slice 6d/6e gates: `IndexScheduler`, the background maintenance driver that repeatedly
//! calls `run_index_job_segment` (slice 6c) on its own so a caller never has to. Covers: automatic
//! backfill/cleanup pickup via polling alone, faster pickup via the wake notification, autonomous
//! reclaim of bare `Failed` generations, automatic terminal `index_jobs` history pruning (slice 6e,
//! `phase3_gate::index_job_history_bound` — the dedicated `prune_index_job_history` unit-style gates
//! live in `tests/index_job_history.rs`), clean close (no leaked gate/handle), and transient I/O
//! failures backing off without falsely terminalizing a job or corrupting its progress.
#![cfg(unix)]

use grax_core::{LabelId, PropKeyId, Value};
use grax_storage::{
    Database, FaultPlan, IndexReadProduct, IndexScheduler, IndexState, JobStatus, SchedulerConfig,
    SchedulerState, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A config whose periodic fallback is effectively never — so only an explicit wake (not the poll)
/// can advance the worker within a test window. Used to observe wake/park behavior deterministically.
fn long_poll_config() -> SchedulerConfig {
    SchedulerConfig {
        batch_size: 4,
        poll_interval: Duration::from_secs(3600),
        base_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(200),
    }
}

type Props = BTreeMap<PropKeyId, Value>;

/// Phase R Slice 7g Story 6: a checked-cleanup, lease-protected owned database for scheduler tests
/// that create exactly once with default limits and never reopen. Every scheduler spawn takes an
/// `Arc<Database>` clone, not a bare `Database`, so this mirrors `db.rs`'s own `owned_db` helper
/// but produces `OwnedTemporaryDatabase<Arc<Database>>`.
fn owned_db(tag: &str) -> OwnedTemporaryDatabase<Arc<Database>> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new)).unwrap()
}

fn fast_config() -> SchedulerConfig {
    SchedulerConfig {
        batch_size: 4,
        poll_interval: Duration::from_millis(20),
        base_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(200),
    }
}

fn wait_until<F: FnMut() -> bool>(mut cond: F, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if cond() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn scheduler_drives_backfill_to_online_via_polling_alone() {
    let owned = owned_db("poll-online");
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    for i in 0..15u64 {
        let mut props = Props::new();
        props.insert(prop, Value::Int(i as i64));
        db.create_node(vec![label], props).unwrap();
    }

    // create_index is called directly on `db`, never through the scheduler wrapper, so only
    // periodic polling (never an explicit wake) can discover and drive it.
    let job_id = db.create_index(label, prop).unwrap();
    let scheduler = IndexScheduler::spawn_with_config(db.clone(), fast_config()).unwrap();

    let (index_id, generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    let reached_online = wait_until(
        || {
            db.snapshot_read()
                .unwrap()
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .map(|r| r.state == IndexState::Online)
                .unwrap_or(false)
        },
        Duration::from_secs(5),
    );
    assert!(
        reached_online,
        "polling alone must drive backfill to Online"
    );
    assert_eq!(
        db.snapshot_read()
            .unwrap()
            .index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        15
    );
    assert_eq!(
        db.snapshot_read()
            .unwrap()
            .index_job(job_id.get())
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Online
    );

    scheduler.close();
    owned.close().unwrap();
}

#[test]
fn scheduler_wake_makes_pickup_much_faster_than_the_poll_interval() {
    let owned = owned_db("wake-fast");
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    for i in 0..5u64 {
        let mut props = Props::new();
        props.insert(prop, Value::Int(i as i64));
        db.create_node(vec![label], props).unwrap();
    }

    // A deliberately long poll interval: reaching Online well inside it proves the wake fired,
    // not the periodic tick.
    let config = SchedulerConfig {
        batch_size: 100,
        poll_interval: Duration::from_secs(10),
        base_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(200),
    };
    let scheduler = IndexScheduler::spawn_with_config(db.clone(), config).unwrap();

    let start = Instant::now();
    scheduler.create_index(label, prop).unwrap();

    let (index_id, generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    let reached_online = wait_until(
        || {
            db.snapshot_read()
                .unwrap()
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .map(|r| r.state == IndexState::Online)
                .unwrap_or(false)
        },
        Duration::from_secs(3),
    );
    assert!(
        reached_online,
        "the wake notification must trigger a re-scan well before the 10s poll interval"
    );
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "took {:?}, expected well under the 10s poll interval",
        start.elapsed()
    );

    scheduler.close();
    owned.close().unwrap();
}

#[test]
fn scheduler_autonomously_reclaims_bare_failed_generations() {
    let owned = owned_db("reclaim-failed");
    let db = owned.handle();
    let baseline = db.refused_writes_for_test();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    let mut bad = Props::new();
    bad.insert(prop, Value::Map(BTreeMap::new()));
    db.create_node(vec![label], bad).unwrap();

    // Called directly, not through the scheduler wrapper -- discovery must come from the
    // scheduler's own periodic reclaim scan, not a notification about this specific call.
    let create_job = db.create_index(label, prop).unwrap();
    let (index_id, generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();

    let scheduler = IndexScheduler::spawn_with_config(db.clone(), fast_config()).unwrap();

    // First it fails (unencodable existing data). The scheduler's own reclaim scan runs at the head of
    // the very next tick with no intervening idle wait (`run_tick` reclaims before re-scanning; the
    // worker loops immediately while it makes progress), so on a fast host the transient `Failed`
    // catalog state can already be reclaimed away by the time this polls. Accept either: still `Failed`,
    // or already reclaimed (row gone). A build that wrongly SUCCEEDED would sit at `Online` (never
    // `Failed`, never removed) and still time out here. That the build genuinely failed — not silently
    // skipped or built `Online` — is additionally proven deterministically below by the create job's
    // terminal `Failed` status and the empty entry count, both of which survive the reclaim.
    let reached_failed_or_reclaimed = wait_until(
        || match db
            .snapshot_read()
            .unwrap()
            .index_catalog(index_id.get(), generation.get())
            .unwrap()
        {
            Some(r) => r.state == IndexState::Failed,
            None => true,
        },
        Duration::from_secs(5),
    );
    assert!(reached_failed_or_reclaimed);

    // ...and then, with no DROP INDEX ever called, the scheduler notices on its own and cleans it
    // up: the catalog row disappears entirely (there is no `IndexState::Removed`).
    let reclaimed = wait_until(
        || {
            db.snapshot_read()
                .unwrap()
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .is_none()
        },
        Duration::from_secs(5),
    );
    assert!(
        reclaimed,
        "a bare Failed generation must be cleaned up without any DROP INDEX call"
    );

    let view = db.snapshot_read().unwrap();
    assert_eq!(
        view.index_job(create_job.get()).unwrap().unwrap().status,
        JobStatus::Failed,
        "the original create job's own terminal status is untouched by the autonomous cleanup"
    );
    assert_eq!(
        view.index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        0
    );
    drop(view);

    scheduler.close();
    assert_eq!(
        db.refused_writes_for_test(),
        baseline,
        "no write was refused while the scheduler reclaimed a generation"
    );

    // After the failed generation is fully reclaimed, the (label, prop) must remain usable: a fresh
    // CREATE INDEX must register a brand-new generation, not error on a dangling `index_by_definition`
    // entry left pointing at the removed generation.
    let retry = db.create_index(label, prop);
    assert!(
        retry.is_ok(),
        "create_index after an autonomous reclaim must not see a dangling definition: {retry:?}"
    );
    let (new_index_id, _new_gen) = db
        .snapshot_read()
        .unwrap()
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    assert_ne!(
        new_index_id, index_id,
        "the reused (label, prop) must map to a fresh generation, not the reclaimed one"
    );

    owned.close().unwrap();
}

#[test]
fn scheduler_close_leaves_no_leaked_gate_and_a_subsequent_write_still_works() {
    let owned = owned_db("close-clean");
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    // Many more segments than the worker can run before the close below reaches it.
    let w = db.begin_write().unwrap();
    w.ingest(|b| {
        for i in 0..5_000u64 {
            let mut props = Props::new();
            props.insert(prop, Value::Int(i as i64));
            b.create_node(vec![label], props)?;
        }
        Ok(())
    })
    .unwrap();
    w.commit().unwrap();
    let job = db.create_index(label, prop).unwrap();

    let scheduler = IndexScheduler::spawn_with_config(db.clone(), fast_config()).unwrap();
    assert!(wait_until(
        || scheduler.segments_started() >= 1,
        Duration::from_secs(10)
    ));
    scheduler.close();

    let view = db.snapshot_read().unwrap();
    assert_ne!(
        view.index_job(job.get()).unwrap().unwrap().status,
        JobStatus::Online,
        "the close must have interrupted the build"
    );
    drop(view);
    assert!(
        !db.write_txn_active(),
        "close must not leave a write handle registered"
    );
    // The gate must not be stuck holding the maintenance permit: a fresh foreground write proceeds
    // immediately.
    let start = Instant::now();
    db.create_node(vec![], Props::new()).unwrap();
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "a foreground write after close must not block on a leaked gate permit"
    );

    owned.close().unwrap();
}

#[test]
fn scheduler_spawn_then_immediate_close_does_not_hang() {
    let owned = owned_db("close-immediate");
    let db = owned.handle();
    let scheduler = IndexScheduler::spawn_with_config(db.clone(), fast_config()).unwrap();
    scheduler.close();
    owned.close().unwrap();
}

#[test]
fn scheduler_prunes_terminal_job_history_automatically() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("prune-auto").unwrap());
    let limits = WriteLimits {
        max_index_job_history: 2,
        ..WriteLimits::default()
    };
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits).map(Arc::new)
    })
    .unwrap();
    let db = owned.handle();
    let baseline = db.refused_writes_for_test();
    let scheduler = IndexScheduler::spawn_with_config(db.clone(), fast_config()).unwrap();

    // The oldest job of the run: its create job is cancelled by its own drop_index call below, and
    // the scheduler (not us) drives the resulting cleanup job to Removed on its own.
    let oldest = db.create_index(LabelId(0), PropKeyId(0)).unwrap();
    db.drop_index(LabelId(0), PropKeyId(0)).unwrap();
    for i in 1..4u32 {
        db.create_index(LabelId(i), PropKeyId(i)).unwrap();
        db.drop_index(LabelId(i), PropKeyId(i)).unwrap();
    }

    let pruned = wait_until(
        || {
            db.snapshot_read()
                .unwrap()
                .index_job(oldest.get())
                .unwrap()
                .is_none()
        },
        Duration::from_secs(5),
    );
    assert!(
        pruned,
        "the scheduler must prune old terminal job history on its own, with no explicit prune call"
    );

    scheduler.close();
    assert_eq!(
        db.refused_writes_for_test(),
        baseline,
        "no write was refused while the scheduler pruned job history"
    );
    owned.close().unwrap();
}

// ---- transient I/O fault injection ------------------------------------------------------------

/// The sole FI-06 neutral-constructor call site: a fresh database wrapped in the facade, armed by
/// the returned `FaultPlan`. All three consumers below share this one constructor.
fn open_backend(
    authority: &TemporaryCleanupAuthority,
) -> (OwnedTemporaryDatabase<Arc<Database>>, FaultPlan) {
    let plan = FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone()).map(Arc::new)
    })
    .unwrap();
    (owned, plan)
}

#[test]
fn scheduler_backs_off_on_transient_failure_without_false_terminal_state_then_recovers() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("flaky").unwrap());
    let (owned, plan) = open_backend(&authority);
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    for i in 0..30u64 {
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

    plan.arm_intermittent_commit_failure();
    let scheduler = IndexScheduler::spawn_with_config(
        db.clone(),
        SchedulerConfig {
            batch_size: 4,
            poll_interval: Duration::from_millis(20),
            base_backoff: Duration::from_millis(2),
            max_backoff: Duration::from_millis(50),
        },
    )
    .unwrap();

    // Let it fail and back off repeatedly.
    let saw_failures = wait_until(
        || scheduler.consecutive_failures() >= 3,
        Duration::from_secs(5),
    );
    assert!(
        saw_failures,
        "sustained write failures must register as consecutive failures"
    );

    let row = db
        .snapshot_read()
        .unwrap()
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(
        row.state,
        IndexState::Building,
        "a transient I/O failure must never falsely terminalize the generation"
    );
    assert_eq!(
        row.watermark, None,
        "no segment could have committed while every write fails, so the watermark cannot have advanced"
    );
    assert_eq!(
        db.snapshot_read()
            .unwrap()
            .index_job(job_id.get())
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Building,
        "the job must not have been falsely marked Failed either"
    );

    // Recovery, mirroring `tests/crash.rs`'s disk-full convention: close and reopen with a healthy
    // backend rather than un-arming the same handle.
    scheduler.close();
    drop(owned);
    let owned2 =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path).map(Arc::new))
            .expect("reopen after transient failures");
    let db2 = owned2.handle();
    let scheduler2 = IndexScheduler::spawn_with_config(db2.clone(), fast_config()).unwrap();
    let recovered = wait_until(
        || {
            db2.snapshot_read()
                .unwrap()
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .map(|r| r.state == IndexState::Online)
                .unwrap_or(false)
        },
        Duration::from_secs(5),
    );
    assert!(
        recovered,
        "reopen must resume backfill from durable progress and complete it"
    );
    assert_eq!(
        db2.snapshot_read()
            .unwrap()
            .index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        30
    );

    scheduler2.close();
    owned2.close().unwrap();
}

/// Slice 20.1 (S3): the drop-cleanup counterpart of the build transient-failure gate. A segmented
/// `DROP INDEX` cleanup that hits sustained transient write failures backs off WITHOUT falsely
/// terminalizing the job (it stays `Dropping`, removes no entry, advances no progress); a reopen with
/// a healthy backend then resumes the cleanup from durable state and drives it to terminal `Removed`.
#[test]
fn drop_segment_transient_failure_no_false_terminal_state_then_recovers() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("flaky-drop").unwrap());
    let (owned, plan) = open_backend(&authority);
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    for i in 0..30u64 {
        let mut props = Props::new();
        props.insert(prop, Value::Int(i as i64));
        db.create_node(vec![label], props).unwrap();
    }
    db.create_index(label, prop).unwrap();
    let (index_id, generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();

    // Build to Online with a healthy backend, then close that scheduler.
    let s0 = IndexScheduler::spawn_with_config(db.clone(), fast_config()).unwrap();
    assert!(
        wait_until(
            || db
                .snapshot_read()
                .unwrap()
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .map(|r| r.state == IndexState::Online)
                .unwrap_or(false),
            Duration::from_secs(5),
        ),
        "the index must build to Online before we drop it"
    );
    s0.close();

    // Register the drop, then make every write fail during cleanup.
    let drop_job = db.drop_index(label, prop).unwrap();
    plan.arm_intermittent_commit_failure();
    let scheduler = IndexScheduler::spawn_with_config(
        db.clone(),
        SchedulerConfig {
            batch_size: 4,
            poll_interval: Duration::from_millis(20),
            base_backoff: Duration::from_millis(2),
            max_backoff: Duration::from_millis(50),
        },
    )
    .unwrap();

    let saw_failures = wait_until(
        || scheduler.consecutive_failures() >= 3,
        Duration::from_secs(5),
    );
    assert!(
        saw_failures,
        "sustained write failures must register as consecutive failures"
    );

    // No false terminal: the generation stays Dropping, the cleanup job stays Dropping, and neither
    // records any progress — no entry was removed and no watermark/progress advanced while every
    // write fails.
    let row = db
        .snapshot_read()
        .unwrap()
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(
        row.state,
        IndexState::Dropping,
        "a transient I/O failure must never falsely terminalize the drop"
    );
    assert_eq!(
        row.watermark, None,
        "no cleanup segment could commit while every write fails, so the watermark cannot advance"
    );
    let job = db
        .snapshot_read()
        .unwrap()
        .index_job(drop_job.get())
        .unwrap()
        .unwrap();
    assert_eq!(
        job.status,
        JobStatus::Dropping,
        "the cleanup job must not be falsely marked terminal"
    );
    assert_eq!(
        job.progress, None,
        "the cleanup job must record no progress while every write fails"
    );
    assert_eq!(
        db.snapshot_read()
            .unwrap()
            .index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        30,
        "no entry could have been removed while every write fails"
    );

    // Recovery: reopen with a healthy backend; the cleanup resumes and completes to Removed.
    scheduler.close();
    drop(owned);
    let owned2 =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path).map(Arc::new))
            .expect("reopen after transient failures");
    let db2 = owned2.handle();
    let scheduler2 = IndexScheduler::spawn_with_config(db2.clone(), fast_config()).unwrap();
    let recovered = wait_until(
        || {
            db2.snapshot_read()
                .unwrap()
                .index_entry_count(index_id.get(), generation.get())
                .unwrap()
                == 0
        },
        Duration::from_secs(5),
    );
    assert!(
        recovered,
        "reopen must resume cleanup from durable progress and complete it"
    );
    assert_eq!(
        db2.snapshot_read()
            .unwrap()
            .index_job(drop_job.get())
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Removed,
        "the resumed cleanup reaches the terminal Removed state"
    );
    assert!(
        db2.snapshot_read()
            .unwrap()
            .index_catalog(index_id.get(), generation.get())
            .unwrap()
            .is_none(),
        "the dropped generation's catalog row is removed"
    );

    scheduler2.close();
    owned2.close().unwrap();
}

// ============================================================================================
// Slice 02: scheduler singleton, claim-release-on-failure, panic visibility, coalesced wakes.
// ============================================================================================

/// At most one scheduler per live backend: a second `spawn` is refused with the stable singleton
/// error; the first keeps running; after it closes, the claim is released and a fresh spawn succeeds.
#[test]
fn singleton_second_spawn_on_same_backend_is_refused() {
    let owned = owned_db("singleton");
    let db = owned.handle();
    let s1 = IndexScheduler::spawn_with_config(db.clone(), fast_config()).unwrap();

    let second = IndexScheduler::spawn_with_config(db.clone(), fast_config());
    assert!(
        matches!(second.err(), Some(StorageError::SchedulerAlreadyRunning)),
        "a second scheduler on the same live backend must be refused"
    );
    assert_eq!(
        s1.state(),
        SchedulerState::Running,
        "the first scheduler is untouched"
    );

    s1.close(); // releases the singleton claim
    let s3 = IndexScheduler::spawn_with_config(db.clone(), fast_config()).unwrap();
    assert_eq!(s3.state(), SchedulerState::Running);
    s3.close();

    owned.close().unwrap();
}

// Several Slice 02 proofs need the `#[cfg(test)]` fault-injection / in-segment-barrier seams, which
// exist only inside `grax-storage`'s own unit-test build (Slice 02 review, majors 2/3/4). They
// therefore live as unit tests in `src/scheduler.rs`, not here:
//   - `spawn_failure_after_claim_releases_singleton_claim` (injected post-claim spawn failure),
//   - `worker_panic_is_visible_via_state_join_and_releases_resources` (injected worker panic),
//   - `concurrent_join_is_a_barrier` (worker held inside a real segment; no joiner returns early),
//   - `shutdown_during_segment_finishes_it_but_starts_no_next` (real in-flight-segment barrier).

/// A completed `join()` releases the singleton claim and governor reservation *immediately* (not
/// deferred to `Drop`): after `begin_shutdown()` + `join()`, a fresh scheduler starts on the same live
/// backend even while the joined handle is still in scope (Slice 02 review, blocker 2).
#[test]
fn claim_and_reservation_released_immediately_after_join() {
    let owned = owned_db("release-on-join");
    let db = owned.handle();
    let s = IndexScheduler::spawn_with_config(db.clone(), long_poll_config()).unwrap();
    assert!(wait_until(|| s.idle_waits() >= 1, Duration::from_secs(10)));

    s.begin_shutdown();
    s.join().expect("clean join");
    assert_eq!(s.state(), SchedulerState::Stopped);

    // `s` is deliberately NOT dropped: if join had left the claim/reservation for Drop, this spawn
    // would fail with `SchedulerAlreadyRunning` (or exhaust the reservation).
    let s2 = IndexScheduler::spawn_with_config(db.clone(), fast_config())
        .expect("a completed join must release the claim so a fresh scheduler starts");
    assert_eq!(s2.state(), SchedulerState::Running);
    s2.close();

    drop(s); // idempotent: handle already taken; nothing more to release
    owned.close().unwrap();
}

/// A committed `DROP INDEX` (not only `CREATE`) publishes exactly one post-commit wake and drives the
/// cleanup to completion well before the long poll fallback (Slice 02 resumable-work wake).
#[test]
fn drop_registration_wakes_scheduler() {
    let owned = owned_db("drop-wake");
    let db = owned.handle();
    let label = LabelId(7);
    let prop = PropKeyId(7);
    let s = IndexScheduler::spawn_with_config(db.clone(), long_poll_config()).unwrap();

    // Bring an index Online first (CREATE wakes it), then wait for it to re-park.
    db.create_index(label, prop).unwrap();
    let (index_id, generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    assert!(wait_until(
        || db
            .snapshot_read()
            .unwrap()
            .index_catalog(index_id.get(), generation.get())
            .unwrap()
            .map(|r| r.state == IndexState::Online)
            .unwrap_or(false),
        Duration::from_secs(10)
    ));
    assert!(wait_until(|| s.idle_waits() >= 1, Duration::from_secs(10)));

    // The DROP commit publishes exactly one wake (nothing else publishes in this window).
    let wakes_before = db.post_commit_wake_count();
    db.drop_index(label, prop).unwrap();
    assert_eq!(
        db.post_commit_wake_count(),
        wakes_before + 1,
        "a committed DROP INDEX publishes exactly one post-commit wake"
    );

    // The woken scheduler completes the cleanup (the dropped generation's catalog row disappears)
    // well before the 1h poll could fire.
    let removed = wait_until(
        || {
            db.snapshot_read()
                .unwrap()
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .is_none()
        },
        Duration::from_secs(10),
    );
    assert!(
        removed,
        "the woken scheduler must complete the DROP cleanup before the long poll fallback"
    );

    s.close();
    owned.close().unwrap();
}

/// A rolled-back write that created cleanup work inside its txn publishes NO post-commit wake, and its
/// Building->Failed transition is itself rolled back (the generation stays `Building`).
#[test]
fn rollback_produces_no_wake() {
    let owned = owned_db("rollback-no-wake");
    let db = owned.handle();
    let label = LabelId(3);
    let prop = PropKeyId(3);

    // A Building generation with no scheduler running, so it stays Building until we act.
    db.create_index(label, prop).unwrap();
    let (index_id, generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    let wakes_before = db.post_commit_wake_count();

    // In an explicit txn, an unencodable value transitions the Building generation to Failed (cleanup
    // work is created *inside* the txn) — but we ROLL BACK. No commit => no wake.
    let w = db.begin_write().unwrap();
    let mut props = Props::new();
    props.insert(prop, Value::Map(BTreeMap::new()));
    w.create_node(vec![label], props).unwrap();
    w.rollback();

    assert_eq!(
        db.post_commit_wake_count(),
        wakes_before,
        "a rolled-back write that created cleanup work must publish no wake"
    );
    // The Failed transition was rolled back too: the generation is still Building.
    assert_eq!(
        db.snapshot_read()
            .unwrap()
            .index_catalog(index_id.get(), generation.get())
            .unwrap()
            .unwrap()
            .state,
        IndexState::Building,
        "the rolled-back Failed transition must not have persisted"
    );

    owned.close().unwrap();
}

/// A write whose durable *commit* fails publishes NO post-commit wake: the wake is emitted strictly after
/// `commit()` returns Ok, so a failed commit (here: an armed fault plan) cannot advertise work that
/// did not durably land. This covers the failed-commit path, distinct from explicit rollback.
#[test]
fn failed_commit_publishes_no_wake() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("failed-commit-no-wake").unwrap(),
    );
    let (owned, plan) = open_backend(&authority);
    let db = owned.handle();

    // Arm the plan to fail every data write, then attempt a CREATE INDEX. `create_index_impl`
    // flags scheduler work inside the txn, but the durable commit fails, so `commit()` returns Err
    // *before* reaching the post-commit wake.
    plan.arm_intermittent_commit_failure();
    let wakes_before = db.post_commit_wake_count();
    let r = db.create_index(LabelId(1), PropKeyId(1));
    assert!(r.is_err(), "the armed backend must fail the commit");
    assert_eq!(
        db.post_commit_wake_count(),
        wakes_before,
        "a failed commit must publish no post-commit wake"
    );

    owned.close().unwrap();
}

/// A committed *foreground* mutation (not a DDL call) that transitions a Building generation to Failed
/// publishes exactly one post-commit wake, so the resulting reclaim work does not depend solely on the
/// periodic scan (Slice 02 review, major 5); an ordinary mutation that creates no such work publishes
/// none. End-to-end, a scheduler then reclaims the Failed generation.
#[test]
fn foreground_mutation_creating_cleanup_work_wakes_scheduler() {
    let owned = owned_db("fg-cleanup-wake");
    let db = owned.handle();
    let label = LabelId(5);
    let prop = PropKeyId(5);

    // A Building generation, no scheduler yet (so it stays Building until we act).
    db.create_index(label, prop).unwrap();
    let (index_id, generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();

    // A committed foreground mutation with an unencodable value moves the generation to Failed and
    // MUST publish exactly one wake.
    let wakes_before = db.post_commit_wake_count();
    let mut props = Props::new();
    props.insert(prop, Value::Map(BTreeMap::new()));
    db.create_node(vec![label], props).unwrap();
    assert_eq!(
        db.post_commit_wake_count(),
        wakes_before + 1,
        "a foreground mutation that creates cleanup work publishes exactly one wake"
    );

    // An ordinary mutation that creates no scheduler work publishes none.
    let wakes_after = db.post_commit_wake_count();
    db.create_node(vec![], Props::new()).unwrap();
    assert_eq!(
        db.post_commit_wake_count(),
        wakes_after,
        "a mutation that creates no scheduler work must publish no wake"
    );

    // End-to-end: a scheduler started now discovers and reclaims the bare Failed generation.
    let s = IndexScheduler::spawn_with_config(db.clone(), fast_config()).unwrap();
    let reclaimed = wait_until(
        || {
            db.snapshot_read()
                .unwrap()
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .is_none()
        },
        Duration::from_secs(10),
    );
    assert!(reclaimed, "the Failed generation must be reclaimed");
    s.close();

    owned.close().unwrap();
}

/// Coalesced wakes cannot spin the worker or run phantom work: with no jobs due, a storm of `wake()`
/// calls leaves the scheduler healthy (no failures, no segments), and it shuts down promptly — the
/// pending-wake queue is a single bool, so it cannot grow unbounded.
#[test]
fn coalesced_wakes_stay_healthy_no_hot_loop() {
    let owned = owned_db("coalesce");
    let db = owned.handle();
    let s = IndexScheduler::spawn_with_config(db.clone(), long_poll_config()).unwrap();

    assert!(wait_until(|| s.idle_waits() >= 1, Duration::from_secs(10)));
    for _ in 0..10_000 {
        s.wake();
    }
    // The worker re-scans and re-parks; with no jobs it runs no segments and records no failures,
    // regardless of how many wakes were coalesced.
    assert!(wait_until(|| s.idle_waits() >= 2, Duration::from_secs(10)));
    // A spinning worker passes the line above fastest; a parked one stops counting.
    assert!(
        wait_until(
            || {
                let before = s.idle_waits();
                std::thread::sleep(Duration::from_millis(200));
                s.idle_waits() == before
            },
            Duration::from_secs(10)
        ),
        "the worker never came to rest after the wakes"
    );
    assert_eq!(
        s.segments_started(),
        0,
        "no jobs due -> no maintenance work from wakes"
    );
    assert_eq!(
        s.consecutive_failures(),
        0,
        "wake storm must not induce failures/spin"
    );
    assert_eq!(s.state(), SchedulerState::Running);

    s.close(); // returns promptly (not stuck in a hot loop)
    owned.close().unwrap();
}

/// Slice 03: shutdown requested while a maintenance segment is still *queued* behind a foreground
/// writer cancels the queued maintenance acquisition promptly and lets the worker stop — it does not
/// have to wait out the foreground writer. Deterministic: the foreground writer holds the lane the
/// whole time; the worker's join returns cleanly while that writer is still held.
#[test]
fn shutdown_cancels_maintenance_queued_behind_foreground_writer() {
    let owned = owned_db("shutdown-cancels-queued-maintenance");
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    // Seed a Building index so the scheduler has a real segment to run.
    for i in 0..8u64 {
        let mut props = Props::new();
        props.insert(prop, Value::Int(i as i64));
        db.create_node(vec![label], props).unwrap();
    }
    db.create_index(label, prop).unwrap();

    // Hold the write lane with a foreground writer so the scheduler's segment must queue behind it.
    let held_txn = db.begin_write().unwrap();

    // Long poll so only the immediate startup scan drives the worker (no periodic tick interference).
    let s = IndexScheduler::spawn_with_config(db.clone(), long_poll_config()).unwrap();

    // Re-bind `held` in a fresh `let` AFTER `s` is declared (Slice 03 review — watchdog-hang finding):
    // Rust drops locals in REVERSE declaration order, so `held` (declared last) now drops BEFORE `s`
    // on every exit path, including an assertion panic below. `IndexScheduler::drop` synchronously
    // joins its worker; if `s` dropped first while the worker were still queued behind a live `held`,
    // that join could deadlock waiting for a lane that never frees — turning a test failure into a
    // process hang instead of a clean failure at the watchdog above.
    let held = held_txn;

    // The worker's segment acquisition queues behind the held foreground writer.
    assert!(
        wait_until(|| db.write_waiter_count() >= 1, Duration::from_secs(10)),
        "the scheduler's maintenance segment must be queued behind the foreground writer"
    );

    // Request shutdown while the maintenance op is queued (not yet acquired). Its gate wait is
    // cancelled promptly, so the worker stops WITHOUT the foreground writer ever releasing.
    s.begin_shutdown();
    assert!(
        wait_until(
            || s.state() == SchedulerState::Stopped,
            Duration::from_secs(10)
        ),
        "the queued maintenance acquisition must be cancelled so the worker stops promptly"
    );
    s.join()
        .expect("clean stop after cancelling a queued maintenance wait");
    assert_eq!(s.state(), SchedulerState::Stopped);
    // The queued maintenance ticket is gone; only the still-held foreground writer remains (0 waiters).
    assert_eq!(
        db.write_waiter_count(),
        0,
        "the cancelled maintenance ticket left the queue"
    );

    // The foreground writer was untouched the whole time; it commits normally now.
    held.commit().unwrap();

    drop(s);
    owned.close().unwrap();
}

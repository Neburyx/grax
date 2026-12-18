//! Phase 3 slice 6e gate: `Database::prune_index_job_history` (`phase3_gate::index_job_history_bound`,
//! ADR-060) — terminal `index_jobs` rows are bounded by `WriteLimits::max_index_job_history`, oldest
//! first by `IndexJobId` (allocation order == chronological order); active (`Building`/`Dropping`)
//! rows are never counted against the bound and never pruned, however old they are relative to
//! newer terminal rows.
#![cfg(unix)]

use grax_core::{LabelId, PropKeyId};
use grax_storage::{Database, IndexJobId, JobStatus, SegmentOutcome, WriteLimits};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// `CREATE INDEX` then immediately `DROP INDEX` (no nodes exist, so there's nothing to back-fill or
/// clean up): the create job is cancelled (terminal) in the same commit as the drop, and the
/// resulting cleanup job reaches `Removed` in its very first (and only) segment, since it finds an
/// empty generation. Two terminal jobs per call, cheaply, with no backfill data needed.
fn cycle(db: &Database, label: LabelId, prop: PropKeyId) -> (IndexJobId, IndexJobId) {
    let create_job = db.create_index(label, prop).unwrap();
    let cleanup_job = db.drop_index(label, prop).unwrap();
    let outcome = db.run_index_job_segment(cleanup_job, 100).unwrap();
    assert_eq!(outcome, SegmentOutcome::Completed);
    (create_job, cleanup_job)
}

#[test]
fn prune_removes_oldest_terminal_jobs_past_the_cap() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("oldest").unwrap());
    let limits = WriteLimits {
        max_index_job_history: 4,
        ..WriteLimits::default()
    };
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap();
    let db = owned.handle();
    let baseline = db.refused_writes_for_test();

    let mut all_jobs = Vec::new();
    for i in 0..5u32 {
        let (c, d) = cycle(db, LabelId(i), PropKeyId(i));
        all_jobs.push(c);
        all_jobs.push(d);
    }
    assert_eq!(all_jobs.len(), 10);

    let removed = db.prune_index_job_history().unwrap();
    assert_eq!(removed, 6, "10 terminal rows, cap 4 -> 6 removed");

    let view = db.snapshot_read().unwrap();
    for &old in &all_jobs[..6] {
        assert!(
            view.index_job(old.get()).unwrap().is_none(),
            "job {old:?} (older) should have been pruned"
        );
    }
    for &kept in &all_jobs[6..] {
        assert!(
            view.index_job(kept.get()).unwrap().is_some(),
            "job {kept:?} (newer) should have been kept"
        );
    }

    // Stable: calling again once at the cap removes nothing more.
    assert_eq!(db.prune_index_job_history().unwrap(), 0);
    assert_eq!(
        db.refused_writes_for_test(),
        baseline,
        "no write was refused while history was pruned"
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn prune_never_removes_an_active_job_even_if_it_is_the_oldest() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("active-oldest").unwrap());
    let limits = WriteLimits {
        max_index_job_history: 2,
        ..WriteLimits::default()
    };
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap();
    let db = owned.handle();

    // The oldest job of all: left `Building` forever (never driven, never dropped).
    let old_active = db.create_index(LabelId(99), PropKeyId(99)).unwrap();

    // Several strictly newer terminal jobs, well past the cap.
    let mut terminal_jobs = Vec::new();
    for i in 0..4u32 {
        let (c, d) = cycle(db, LabelId(i), PropKeyId(i));
        terminal_jobs.push(c);
        terminal_jobs.push(d);
    }

    let removed = db.prune_index_job_history().unwrap();
    assert_eq!(removed, terminal_jobs.len() as u64 - 2);

    let view = db.snapshot_read().unwrap();
    assert!(
        view.index_job(old_active.get()).unwrap().is_some(),
        "an active job must never be pruned, no matter how old"
    );
    assert_eq!(
        view.index_job(old_active.get()).unwrap().unwrap().status,
        JobStatus::Building
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn prune_is_a_noop_below_the_cap() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("below-cap").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle(); // default cap (1000) far above anything created here
    let (c, d) = cycle(db, LabelId(1), PropKeyId(1));

    assert_eq!(db.prune_index_job_history().unwrap(), 0);

    let view = db.snapshot_read().unwrap();
    assert!(view.index_job(c.get()).unwrap().is_some());
    assert!(view.index_job(d.get()).unwrap().is_some());

    drop(view);
    owned.close().unwrap();
}

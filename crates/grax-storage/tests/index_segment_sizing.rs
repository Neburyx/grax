//! The scheduler sizes each backfill and cleanup segment so it provably fits the mutation limit:
//! work many times larger than one transaction completes over many segments, each accounted inside
//! the limit, while an explicit size that does not fit is still refused.
#![cfg(unix)]

mod segment_support;

use grax_core::{ErrorCode, Value};
use grax_storage::{IndexReadProduct, JobStatus, SegmentOutcome, StorageError, WriteLimits};
use segment_support::*;

/// The rows of the same work done without any limit.
fn reference(tag: &str, kind: Kind, values: &[Option<Value>]) -> StoreRows {
    let fx = fixture(tag, WriteLimits::default(), values.to_vec(), kind);
    finish(fx.db(), fx.job);
    fx.rows()
}

fn entries(fx: &Fixture) -> u64 {
    fx.db()
        .snapshot_read()
        .unwrap()
        .index_entry_count(fx.index.get(), fx.generation.get())
        .unwrap()
}

#[test]
fn cleanup_many_times_one_transaction_reaches_removed_inside_the_limit() {
    let values = ints(100);
    let expected = reference("sz-clean-ref", Kind::Cleanup, &values);
    let fx = fixture("sz-clean", limits(40, DEFAULT_BYTES), values, Kind::Cleanup);
    let commits = fx.db().commit_seq().unwrap();
    let log = run_to_end(&fx, 512);

    // Twelve entries fit beside the four rows a last segment writes: 3 * 12 + 2 per full segment.
    let mut want = vec![(38, 0); 8];
    want.push((16, 0));
    assert_eq!(
        log.iter().map(|s| s.0).collect::<Vec<_>>(),
        want.iter().map(|s| s.0).collect::<Vec<_>>()
    );
    assert!(log.iter().all(|&(mutations, _)| mutations <= 40));
    assert_eq!(fx.db().commit_seq().unwrap() - commits, log.len() as u64);
    assert_eq!(fx.status(), Some(JobStatus::Removed));
    assert_same_work(&fx, &expected, "cleanup");
    assert!(family(&fx.rows(), "prop_index").is_empty());
}

#[test]
fn backfill_many_times_one_transaction_reaches_online_inside_the_limit() {
    let values = ints(100);
    let expected = reference("sz-build-ref", Kind::Backfill, &values);
    let fx = fixture(
        "sz-build",
        limits(40, DEFAULT_BYTES),
        values,
        Kind::Backfill,
    );
    let commits = fx.db().commit_seq().unwrap();
    let log = run_to_end(&fx, 512);

    let mut want = vec![38; 8];
    want.push(14);
    assert_eq!(log.iter().map(|s| s.0).collect::<Vec<_>>(), want);
    assert_eq!(fx.db().commit_seq().unwrap() - commits, log.len() as u64);
    assert_eq!(fx.status(), Some(JobStatus::Online));
    assert_eq!(entries(&fx), 100);
    assert_same_work(&fx, &expected, "backfill");
}

#[test]
fn the_derived_size_is_the_largest_that_provably_fits() {
    // A last cleanup segment writes four fixed rows and a backfill segment two; every entry may
    // cost three mutations. One mutation below the exact fit of n entries gives n - 1.
    for (kind, cap, first) in [
        (Kind::Cleanup, 40, 3 * 12 + 2),
        (Kind::Cleanup, 39, 3 * 11 + 2),
        (Kind::Backfill, 38, 3 * 12 + 2),
        (Kind::Backfill, 37, 3 * 11 + 2),
    ] {
        let fx = fixture(
            &format!("sz-exact-{cap}-{}", matches!(kind, Kind::Cleanup)),
            limits(cap, DEFAULT_BYTES),
            ints(30),
            kind,
        );
        let log = run_to_end(&fx, 512);
        assert_eq!(log[0].0, first, "cap {cap}");
        assert!(
            log.iter().all(|&(mutations, _)| mutations <= cap),
            "cap {cap}"
        );
        assert!(fx.status().unwrap().is_terminal());
    }
}

#[test]
fn a_requested_size_below_the_derived_one_is_kept() {
    let fx = fixture(
        "sz-small",
        limits(40, DEFAULT_BYTES),
        ints(30),
        Kind::Backfill,
    );
    let log = run_to_end(&fx, 5);
    assert_eq!(
        log.iter().map(|s| s.0).collect::<Vec<_>>(),
        [17, 17, 17, 17, 17, 17]
    );
}

#[test]
fn the_size_assumes_every_value_is_new_so_repeated_values_stay_inside_the_limit() {
    let values = vec![Some(Value::Int(7)); 30];
    let expected = reference("sz-dup-ref", Kind::Backfill, &values);
    let fx = fixture("sz-dup", limits(38, DEFAULT_BYTES), values, Kind::Backfill);
    let log = run_to_end(&fx, 512);
    // Twelve entries per segment as for distinct values; only the first of all is a new value.
    assert_eq!(log.iter().map(|s| s.0).collect::<Vec<_>>(), [27, 26, 14]);
    assert_same_work(&fx, &expected, "duplicates");
}

#[test]
fn a_limit_that_fits_one_entry_runs_single_entry_segments_charged_exactly_then_refuses_the_last() {
    // Below seven mutations no entry count is provable, so one entry runs and is charged at its
    // exact cost: two entries and two rows fit; the last needs the four closing writes and does not.
    let values = ints(3);
    let fx = fixture(
        "sz-one",
        limits(6, DEFAULT_BYTES),
        values.clone(),
        Kind::Cleanup,
    );
    let before = fx.rows();
    let log = run_until_refused(&fx, 512);
    assert_eq!(log.iter().map(|s| s.0).collect::<Vec<_>>(), [5, 5]);

    let twin = fixture("sz-one-ref", WriteLimits::default(), values, Kind::Cleanup);
    for _ in 0..2 {
        assert_eq!(
            twin.db().run_index_job_segment(twin.job, 1).unwrap(),
            SegmentOutcome::Progressed
        );
    }
    assert_same_work(&fx, &twin.rows(), "after two single-entry segments");
    assert_ne!(fx.rows(), before);
    assert_eq!(fx.status(), Some(JobStatus::Dropping));
    drop(fx.db().begin_write().unwrap());
}

#[test]
fn a_limit_below_one_entry_refuses_and_changes_nothing() {
    let fx = fixture(
        "sz-unfit",
        limits(4, DEFAULT_BYTES),
        ints(3),
        Kind::Backfill,
    );
    let (rows, commits) = (fx.rows(), fx.db().commit_seq().unwrap());
    let log = run_until_refused(&fx, 512);
    assert!(log.is_empty());
    assert_eq!(fx.rows(), rows);
    assert_eq!(fx.db().commit_seq().unwrap(), commits);
    assert_eq!(fx.status(), Some(JobStatus::Building));
    drop(fx.db().begin_write().unwrap());
}

#[test]
fn an_explicit_size_that_does_not_fit_is_still_refused_and_one_that_fits_runs() {
    let fx = fixture(
        "sz-explicit",
        limits(40, DEFAULT_BYTES),
        ints(30),
        Kind::Cleanup,
    );
    let db = fx.db();
    let (rows, commits) = (fx.rows(), db.commit_seq().unwrap());
    let error = db.run_index_job_segment(fx.job, 20).unwrap_err();
    assert!(
        matches!(error, StorageError::WriteTooLarge { .. }),
        "{error:?}"
    );
    assert_eq!(error.code(), ErrorCode::WriteTooLarge);
    assert_eq!(fx.rows(), rows);
    assert_eq!(db.commit_seq().unwrap(), commits);
    assert!(db.take_segment_log_for_test().unwrap().is_empty());
    drop(db.begin_write().unwrap());

    assert_eq!(
        db.run_index_job_segment(fx.job, 12).unwrap(),
        SegmentOutcome::Progressed
    );
    assert_eq!(
        db.take_segment_log_for_test()
            .unwrap()
            .iter()
            .map(|s| s.0)
            .collect::<Vec<_>>(),
        [38]
    );
}

#[test]
fn only_a_committed_segment_is_logged() {
    let fx = fixture("sz-noop", WriteLimits::default(), ints(10), Kind::Backfill);
    let db = fx.db();
    db.drop_index(segment_support::LABEL, segment_support::PROP)
        .unwrap();
    assert!(db.take_segment_log_for_test().unwrap().is_empty());
    let commits = db.commit_seq().unwrap();
    assert_eq!(
        db.run_index_job_segment(fx.job, 10).unwrap(),
        SegmentOutcome::NoOp
    );
    assert!(
        db.take_segment_log_for_test().unwrap().is_empty(),
        "a no-op segment is not logged"
    );
    assert_eq!(db.commit_seq().unwrap(), commits);

    let live = fixture(
        "sz-commit",
        WriteLimits::default(),
        ints(10),
        Kind::Backfill,
    );
    let commits = live.db().commit_seq().unwrap();
    assert_eq!(
        live.db().run_index_job_segment(live.job, 4).unwrap(),
        SegmentOutcome::Progressed
    );
    assert_eq!(
        live.db().run_index_job_segment(live.job, 100).unwrap(),
        SegmentOutcome::Completed
    );
    assert_eq!(live.db().take_segment_log_for_test().unwrap().len(), 2);
    assert_eq!(live.db().commit_seq().unwrap() - commits, 2);
}

#[test]
fn the_log_says_when_it_cannot_vouch_for_every_segment() {
    let fx = fixture("sz-log", WriteLimits::default(), ints(6), Kind::Backfill);
    let db = fx.db();
    db.arm_segment_log_for_test(2);
    for _ in 0..3 {
        db.run_index_job_segment(fx.job, 1).unwrap();
    }
    assert_eq!(db.take_segment_log_for_test(), None, "overflow is reported");
    db.run_index_job_segment(fx.job, 1).unwrap();
    assert_eq!(db.take_segment_log_for_test().map(|log| log.len()), Some(1));

    let authority = grax_testkit::TemporaryCleanupAuthority::new(
        grax_testkit::TemporaryDatabaseTarget::reserve("sz-unarmed").unwrap(),
    );
    let unarmed = grax_testkit::OwnedTemporaryDatabase::create(&authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    assert_eq!(unarmed.handle().take_segment_log_for_test(), None);
}

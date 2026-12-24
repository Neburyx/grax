//! The scheduler stops each backfill and cleanup segment before its writes would cross the byte
//! limit: large keys and values complete over many segments, each accounted inside the limit. One
//! entry always runs, charged at its exact cost, and a limit below that cost refuses it.
#![cfg(unix)]

mod segment_support;

use grax_core::{ErrorCode, Value};
use grax_storage::{JobStatus, SegmentOutcome, StorageError, WriteLimits};
use segment_support::*;

/// Slack a segment may leave unused beyond one entry: the fixed rows are reserved at their widest
/// encoding, and a backfill also reserves its longest failure text.
const CLEANUP_SLACK: u64 = 24;
const BACKFILL_SLACK: u64 = 400;

fn reference(tag: &str, kind: Kind, values: &[Option<Value>]) -> StoreRows {
    let fx = fixture(tag, WriteLimits::default(), values.to_vec(), kind);
    finish(fx.db(), fx.job);
    fx.rows()
}

/// What one entry of the finished work costs: its key twice (its value's count row is as long) plus
/// 16.
fn entry_cost(finished: &StoreRows) -> u64 {
    family(finished, "prop_index")[0].0.len() as u64 * 2 + 16
}

fn bytes(log: &[(u64, u64)]) -> Vec<u64> {
    log.iter().map(|segment| segment.1).collect()
}

fn byte_limited(kind: Kind, tag: &str, terminal: JobStatus) {
    const CAP: u64 = 3000;
    let values = big_strings(30);
    let expected = reference(&format!("{tag}-ref"), kind, &values);
    let cost = entry_cost(&match kind {
        Kind::Backfill => reference(&format!("{tag}-built"), Kind::Backfill, &values),
        Kind::Cleanup => {
            let built = fixture(
                &format!("{tag}-built"),
                WriteLimits::default(),
                values.clone(),
                Kind::Backfill,
            );
            finish(built.db(), built.job);
            built.rows()
        }
    });
    let fx = fixture(tag, limits(DEFAULT_MUTATIONS, CAP), values, kind);
    let commits = fx.db().commit_seq().unwrap();
    let log = run_to_end(&fx, 512);
    assert_eq!(fx.db().commit_seq().unwrap() - commits, log.len() as u64);

    let used = bytes(&log);
    assert!(used.iter().all(|&b| b <= CAP), "{used:?}");
    assert!(
        used.len() >= 4,
        "thirty entries need many segments: {used:?}"
    );
    let slack = match kind {
        Kind::Cleanup => CLEANUP_SLACK,
        Kind::Backfill => BACKFILL_SLACK,
    };
    for &b in &used[..used.len() - 1] {
        assert!(
            CAP - b < cost + slack,
            "a segment left room for another entry: {used:?}"
        );
    }
    assert_eq!(fx.status(), Some(terminal));
    assert_same_work(&fx, &expected, tag);
}

#[test]
fn cleanup_of_large_keys_stays_inside_the_byte_limit() {
    byte_limited(Kind::Cleanup, "bl-clean", JobStatus::Removed);
}

#[test]
fn backfill_of_large_values_stays_inside_the_byte_limit() {
    byte_limited(Kind::Backfill, "bl-build", JobStatus::Online);
}

/// The most any single-entry segment costs, from a store run with no limit.
fn single_entry_cost(kind: Kind, tag: &str, values: &[Option<Value>]) -> u64 {
    let fx = fixture(tag, WriteLimits::default(), values.to_vec(), kind);
    bytes(&run_to_end(&fx, 1)).into_iter().max().unwrap()
}

fn one_entry_segments(kind: Kind, tag: &str, terminal: JobStatus) {
    let values = big_strings(6);
    let exact = single_entry_cost(kind, &format!("{tag}-probe"), &values);
    let expected = reference(&format!("{tag}-ref"), kind, &values);

    // A limit equal to one entry's exact cost runs one entry at a time and completes.
    let fx = fixture(tag, limits(DEFAULT_MUTATIONS, exact), values.clone(), kind);
    let commits = fx.db().commit_seq().unwrap();
    let log = run_to_end(&fx, 512);
    assert_eq!(fx.db().commit_seq().unwrap() - commits, log.len() as u64);
    assert_eq!(log.len(), 6, "{:?}", bytes(&log));
    assert_eq!(bytes(&log).into_iter().max(), Some(exact));
    assert_eq!(fx.status(), Some(terminal));
    assert_same_work(&fx, &expected, tag);

    // One byte below it, the segment whose exact cost is `exact` is refused and nothing of it
    // persists (for cleanup the closing writes split off, below).
    let below = fixture(
        &format!("{tag}-below"),
        limits(DEFAULT_MUTATIONS, exact - 1),
        values.clone(),
        kind,
    );
    if let Kind::Cleanup = kind {
        // The last entry's removal and the closing writes no longer fit together, so the entry is
        // removed with progress and the closing writes are a commit of their own.
        let log = run_to_end(&below, 512);
        assert_eq!(log.len(), 7, "{:?}", bytes(&log));
        assert!(bytes(&log).iter().all(|&b| b < exact), "{:?}", bytes(&log));
        assert_eq!(below.status(), Some(JobStatus::Removed));
        assert_same_work(&below, &expected, "cleanup finished in a commit of its own");
        return;
    }
    let log = run_until_refused(&below, 512);
    assert!(
        log.len() < 6 && bytes(&log).iter().all(|&b| b < exact),
        "{:?}",
        bytes(&log)
    );
    let twin = fixture(&format!("{tag}-twin"), WriteLimits::default(), values, kind);
    for _ in 0..log.len() {
        assert_eq!(
            twin.db().run_index_job_segment(twin.job, 1).unwrap(),
            SegmentOutcome::Progressed
        );
    }
    assert_same_work(&below, &twin.rows(), "the refused segment left a row");
    assert!(!below.status().unwrap().is_terminal());
    drop(below.db().begin_write().unwrap());
}

#[test]
fn a_cleanup_entry_larger_than_the_room_runs_alone_at_its_exact_cost() {
    one_entry_segments(Kind::Cleanup, "bl-one-clean", JobStatus::Removed);
}

#[test]
fn a_backfill_entry_larger_than_the_room_runs_alone_at_its_exact_cost() {
    one_entry_segments(Kind::Backfill, "bl-one-build", JobStatus::Online);
}

#[test]
fn a_limit_below_the_first_entry_refuses_and_changes_nothing() {
    for (kind, tag) in [
        (Kind::Cleanup, "bl-low-clean"),
        (Kind::Backfill, "bl-low-build"),
    ] {
        let fx = fixture(tag, limits(DEFAULT_MUTATIONS, 200), big_strings(4), kind);
        let (rows, commits) = (fx.rows(), fx.db().commit_seq().unwrap());
        assert!(run_until_refused(&fx, 512).is_empty());
        assert_eq!(fx.rows(), rows, "{tag}");
        assert_eq!(fx.db().commit_seq().unwrap(), commits);
        drop(fx.db().begin_write().unwrap());
    }
}

#[test]
fn nodes_without_the_property_cost_no_bytes_and_never_end_a_segment() {
    // Seven values with five property-less nodes after each: 1850 bytes holds two entries.
    let mut values = Vec::new();
    for value in big_strings(7) {
        values.push(value);
        values.extend(std::iter::repeat_n(None, 5));
    }
    let expected = reference("bl-gap-ref", Kind::Backfill, &values);
    let fx = fixture(
        "bl-gap",
        limits(DEFAULT_MUTATIONS, 1850),
        values,
        Kind::Backfill,
    );
    let log = run_to_end(&fx, 512);
    assert_eq!(log.len(), 4, "{:?}", bytes(&log));
    assert!(bytes(&log).iter().all(|&b| b <= 1850));
    assert_eq!(fx.status(), Some(JobStatus::Online));
    assert_same_work(&fx, &expected, "gaps");
}

#[test]
fn an_explicit_size_over_the_byte_limit_is_still_refused() {
    let fx = fixture(
        "bl-explicit",
        limits(DEFAULT_MUTATIONS, 3000),
        big_strings(30),
        Kind::Cleanup,
    );
    let (rows, commits) = (fx.rows(), fx.db().commit_seq().unwrap());
    let error = fx.db().run_index_job_segment(fx.job, 30).unwrap_err();
    assert!(
        matches!(error, StorageError::WriteTooLarge { .. }),
        "{error:?}"
    );
    assert_eq!(error.code(), ErrorCode::WriteTooLarge);
    assert_eq!(fx.rows(), rows);
    assert_eq!(fx.db().commit_seq().unwrap(), commits);
    assert!(fx.db().take_segment_log_for_test().unwrap().is_empty());
    drop(fx.db().begin_write().unwrap());
}

/// A 303-character value, then a value that cannot be indexed.
fn entry_then_unencodable() -> Vec<Option<Value>> {
    vec![
        Some(Value::Str("x".repeat(303))),
        Some(Value::Map(Default::default())),
    ]
}

#[test]
fn an_entry_taken_past_the_room_is_not_combined_with_a_later_failure() {
    let values = entry_then_unencodable;
    // With no limit both nodes share one segment: the entry and the failure rows.
    let whole = fixture(
        "bl-fail-ref",
        WriteLimits::default(),
        values(),
        Kind::Backfill,
    );
    let combined = run_scheduler(&whole, 512, |_| whole.status() == Some(JobStatus::Failed))[0].1;

    // One byte under that, each piece still fits alone, so the work is two segments.
    let fx = fixture(
        "bl-fail",
        limits(DEFAULT_MUTATIONS, combined - 1),
        values(),
        Kind::Backfill,
    );
    let commits = fx.db().commit_seq().unwrap();
    let log = run_scheduler(&fx, 512, |_| fx.status() == Some(JobStatus::Failed));
    let (progress, failure) = (log[0].1, log[1].1);
    assert!(progress < combined && failure < combined, "{log:?}");
    assert_eq!(fx.status(), Some(JobStatus::Failed));
    assert!(fx.db().commit_seq().unwrap() - commits >= 2);
    // The first segment carries the entry; the failure rows are a segment of their own.
    assert!(progress > failure, "{log:?}");

    // The larger piece is the exact boundary: it completes, one byte below it is refused.
    let exact = progress.max(failure);
    let at = fixture(
        "bl-fail-exact",
        limits(DEFAULT_MUTATIONS, exact),
        values(),
        Kind::Backfill,
    );
    run_scheduler(&at, 512, |_| at.status() == Some(JobStatus::Failed));
    let below = fixture(
        "bl-fail-below",
        limits(DEFAULT_MUTATIONS, exact - 1),
        values(),
        Kind::Backfill,
    );
    // The larger piece is the first segment, so one byte below it nothing at all is committed.
    assert_eq!(exact, progress);
    let (rows, commits) = (below.rows(), below.db().commit_seq().unwrap());
    let log = run_until_refused(&below, 512);
    assert!(log.is_empty(), "{log:?}");
    assert_eq!(below.rows(), rows);
    assert_eq!(below.db().commit_seq().unwrap(), commits);
    assert_eq!(below.status(), Some(JobStatus::Building));
    drop(below.db().begin_write().unwrap());
}

#[test]
fn skipped_nodes_after_an_entry_past_the_room_do_not_widen_its_segment() {
    // A large value, 128 nodes without the property (the watermark's encoding grows past one
    // byte), then a small value.
    let values = || {
        let mut values = big_strings(1);
        values.extend(std::iter::repeat_n(None, 128));
        values.push(Some(Value::Int(1)));
        values
    };
    // The exact cost of node 0 alone.
    let alone = fixture(
        "bl-skip-ref",
        WriteLimits::default(),
        values(),
        Kind::Backfill,
    );
    alone.db().run_index_job_segment(alone.job, 1).unwrap();
    let exact = alone.db().take_segment_log_for_test().unwrap()[0].1;

    let at = fixture(
        "bl-skip",
        limits(DEFAULT_MUTATIONS, exact),
        values(),
        Kind::Backfill,
    );
    let commits = at.db().commit_seq().unwrap();
    let log = run_to_end(&at, 512);
    assert_eq!(at.status(), Some(JobStatus::Online));
    assert_eq!(log.len(), 2, "{log:?}");
    assert_eq!(log[0].1, exact);
    assert_eq!(at.db().commit_seq().unwrap() - commits, 2);
    // The final indexed node was processed: the rows match the same work done without a limit.
    let unlimited = fixture(
        "bl-skip-all",
        WriteLimits::default(),
        values(),
        Kind::Backfill,
    );
    finish(unlimited.db(), unlimited.job);
    assert_same_work(&at, &unlimited.rows(), "skipped nodes");
    assert_eq!(family(&at.rows(), "prop_index").len(), 2);

    let below = fixture(
        "bl-skip-below",
        limits(DEFAULT_MUTATIONS, exact - 1),
        values(),
        Kind::Backfill,
    );
    let (rows, commits) = (below.rows(), below.db().commit_seq().unwrap());
    assert!(run_until_refused(&below, 512).is_empty());
    assert_eq!(below.rows(), rows);
    assert_eq!(below.db().commit_seq().unwrap(), commits);
    drop(below.db().begin_write().unwrap());
}

/// A store whose job record carries a long error payload, which the progress rows keep.
fn with_long_job_error(tag: &str, limits: WriteLimits) -> Fixture {
    let fx = fixture(tag, limits, big_strings(6), Kind::Backfill);
    let db = fx.db();
    let mut record = db
        .snapshot_read()
        .unwrap()
        .index_job(fx.job.get())
        .unwrap()
        .unwrap();
    record.error = Some("e".repeat(1000));
    let w = db.begin_write().unwrap();
    w.set_index_job(fx.job, &record).unwrap();
    w.commit().unwrap();
    fx
}

#[test]
fn a_long_job_error_payload_is_part_of_the_reserve() {
    let reference = with_long_job_error("bl-err-ref", WriteLimits::default());
    reference
        .db()
        .run_index_job_segment(reference.job, 1)
        .unwrap();
    let exact = reference.db().take_segment_log_for_test().unwrap()[0].1;

    let fx = with_long_job_error("bl-err", limits(DEFAULT_MUTATIONS, exact));
    let commits = fx.db().commit_seq().unwrap();
    let log = run_to_end(&fx, 512);
    assert_eq!(fx.status(), Some(JobStatus::Online));
    assert!(bytes(&log).iter().all(|&b| b <= exact), "{:?}", bytes(&log));
    assert_eq!(fx.db().commit_seq().unwrap() - commits, log.len() as u64);
    assert_eq!(family(&fx.rows(), "prop_index").len(), 6);
}

#[test]
fn the_log_says_when_it_cannot_vouch_for_every_segment() {
    let fx = fixture(
        "bl-log",
        WriteLimits::default(),
        big_strings(6),
        Kind::Backfill,
    );
    let db = fx.db();
    db.arm_segment_log_for_test(2);
    for _ in 0..3 {
        db.run_index_job_segment(fx.job, 1).unwrap();
    }
    assert_eq!(db.take_segment_log_for_test(), None, "overflow is reported");
    db.run_index_job_segment(fx.job, 1).unwrap();
    assert_eq!(db.take_segment_log_for_test().map(|log| log.len()), Some(1));

    let authority = grax_testkit::TemporaryCleanupAuthority::new(
        grax_testkit::TemporaryDatabaseTarget::reserve("bl-unarmed").unwrap(),
    );
    let unarmed = grax_testkit::OwnedTemporaryDatabase::create(&authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    assert_eq!(unarmed.handle().take_segment_log_for_test(), None);
}

//! A job that fails on its own rows, or a row or record that cannot be read, is passed over: the
//! rest of the work still runs, the damaged rows stay as they were, and the scheduler reports them.
#![cfg(unix)]

mod bounded_support;
#[allow(dead_code)]
mod segment_support;

use bounded_support::{lane_is_free, run_within, Scheduler};
use grax_core::{ErrorCode, LabelId, NodeId, Value};
use grax_storage::{
    order_key, Database, FailureSubject, Generation, IndexId, IndexJobId, IndexReadProduct,
    IndexState, JobStatus, SchedulerConfig, SchedulerFailure, SchedulerFailures, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use segment_support::{family, limits, parked, wait_until_within, StoreRows, PROP};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const STOP: Duration = Duration::from_secs(30);
const NODES: i64 = 3;

/// Writes `value` under `key` of `family` straight into the closed store.
fn plant(path: &Path, family: &str, key: &[u8], value: &[u8]) {
    let options = rocksdb::Options::default();
    let families = rocksdb::DB::list_cf(&options, path).unwrap();
    let db = rocksdb::DB::open_cf(&options, path, &families).unwrap();
    let handle = db.cf_handle(family).unwrap();
    db.put_cf(&handle, key, value).unwrap();
}

/// The value stored under `key` of `family` in the closed store.
fn raw_row(path: &Path, family: &str, key: &[u8]) -> Vec<u8> {
    let options = rocksdb::Options::default();
    let families = rocksdb::DB::list_cf(&options, path).unwrap();
    let db = rocksdb::DB::open_cf(&options, path, &families).unwrap();
    let handle = db.cf_handle(family).unwrap();
    db.get_cf(&handle, key).unwrap().unwrap()
}

/// One index build over `values`, a node each under `label`.
fn build_over(db: &Database, label: u32, values: Vec<Value>) -> (IndexJobId, Vec<NodeId>) {
    let nodes = values
        .into_iter()
        .map(|value| {
            let props = BTreeMap::from([(PROP, value)]);
            let node = db.create_node(vec![LabelId(label)], props).unwrap();
            lane_is_free(db);
            node
        })
        .collect();
    (db.create_index(LabelId(label), PROP).unwrap(), nodes)
}

fn build(db: &Database, label: u32) -> (IndexJobId, Vec<NodeId>) {
    build_over(db, label, (0..NODES).map(Value::Int).collect())
}

/// What a damage function is given: the job to damage and where its rows are.
struct Target {
    job: IndexJobId,
    index: IndexId,
    generation: Generation,
    nodes: Vec<NodeId>,
}

impl Target {
    fn new(db: &Database, label: u32, job: IndexJobId, nodes: Vec<NodeId>) -> Self {
        let record = db
            .snapshot_read()
            .unwrap()
            .index_job(job.get())
            .unwrap()
            .unwrap();
        assert_eq!(record.label, LabelId(label));
        Self {
            job,
            index: record.index_id,
            generation: record.generation,
            nodes,
        }
    }

    fn catalog_key(&self) -> Vec<u8> {
        [
            self.index.get().to_be_bytes(),
            self.generation.get().to_be_bytes(),
        ]
        .concat()
    }
}

/// A build under `label` and where its rows are.
fn build_target(db: &Database, label: u32) -> Target {
    let (job, nodes) = build(db, label);
    Target::new(db, label, job, nodes)
}

/// A store filled by `seed`, closed, given `damage` and reopened under `limits`, with what `seed`
/// made.
fn damaged_store<T>(
    tag: &str,
    limits: WriteLimits,
    seed: impl FnOnce(&Database) -> T,
    damage: impl FnOnce(&Path, &T),
) -> (OwnedTemporaryDatabase<Arc<Database>>, T) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut seeded = None;
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        let made = seed(&db);
        drop(db);
        damage(path, &made);
        seeded = Some(made);
        Database::open_with_limits(path, limits).map(Arc::new)
    })
    .unwrap();
    (owned, seeded.unwrap())
}

/// Limits that keep `records` finished job records.
fn history(records: u32) -> WriteLimits {
    WriteLimits {
        max_index_job_history: records,
        ..Default::default()
    }
}

/// The rows of one generation: its entries, counters, catalog row and job record.
fn generation_rows(rows: &StoreRows, target: &Target) -> StoreRows {
    let key = target.catalog_key();
    let job = target.job.get().to_be_bytes();
    rows.iter()
        .filter_map(|(family, rows)| {
            let ours = |row: &[u8]| match *family {
                "prop_index" | "stat_index_value_count" => row.starts_with(&key),
                "index_catalog" | "stat_index_entry_count" | "stat_index_distinct_count" => {
                    row == key
                }
                "index_jobs" => row == job,
                _ => false,
            };
            let rows: Vec<_> = rows.iter().filter(|(k, _)| ours(k)).cloned().collect();
            (!rows.is_empty()).then_some((*family, rows))
        })
        .collect()
}

fn status(db: &Database, job: IndexJobId) -> Option<JobStatus> {
    db.snapshot_read()
        .unwrap()
        .index_job(job.get())
        .unwrap()
        .map(|record| record.status)
}

fn state(db: &Database, target: &Target) -> IndexState {
    db.snapshot_read()
        .unwrap()
        .index_catalog(target.index.get(), target.generation.get())
        .unwrap()
        .unwrap()
        .state
}

fn job_failure(job: IndexJobId, code: ErrorCode, consecutive: u32) -> SchedulerFailure {
    SchedulerFailure {
        subject: FailureSubject::Job(job),
        code,
        consecutive,
    }
}

fn job_of(failure: &SchedulerFailure) -> u32 {
    match failure.subject {
        FailureSubject::Job(job) => job.get(),
        other => panic!("{other:?}"),
    }
}

/// Spawns a scheduler that parks after its first tick, and waits for that tick to have failed.
fn first_tick(db: &Arc<Database>) -> Scheduler {
    let scheduler = Scheduler::spawn(db, parked());
    assert!(
        wait_until_within(STOP, || scheduler.consecutive_failures() == 1),
        "the first tick was not a failed one: {:?}",
        scheduler.failures()
    );
    scheduler
}

#[derive(Clone, Copy, PartialEq)]
enum Work {
    Build,
    /// The damaged job is the cleanup of a finished build.
    Cleanup,
}

/// Damage to the closed store, or through the public API of a store opened for it.
type Damage = fn(&Path, &Target);

fn edit(path: &Path, edit: impl FnOnce(&Database)) {
    let db = Database::open(path).unwrap();
    edit(&db);
}

/// Seeds a damaged job ahead of a healthy build, runs one tick and checks that the healthy build
/// finished, that the damaged generation's rows did not change and that the report names it.
fn skipped(tag: &str, work: Work, damage: Damage, code: ErrorCode, reported_job: Option<u32>) {
    let seed = |db: &Database| {
        let (mut job, nodes) = build(db, 1);
        if work == Work::Cleanup {
            run_within(db, job, 100, 2);
            job = db.drop_index(LabelId(1), PROP).unwrap();
        }
        (Target::new(db, 1, job, nodes), build_target(db, 2))
    };
    let (owned, (target, healthy)) = damaged_store(tag, WriteLimits::default(), seed, |path, t| {
        damage(path, &t.0)
    });
    let db = owned.handle();
    let before = generation_rows(&db.store_rows_for_test().unwrap(), &target);
    assert!(before.iter().any(|(family, _)| *family == "index_catalog"));
    if work == Work::Cleanup {
        assert!(before.iter().any(|(family, _)| *family == "prop_index"));
    }

    let mut scheduler = first_tick(db);
    let report = scheduler.failures();
    scheduler.stop();

    let reported = reported_job.map_or(target.job, IndexJobId);
    assert_eq!(report.entries, [job_failure(reported, code, 1)], "{tag}");
    assert!(!report.truncated, "{tag}");
    assert_eq!(state(db, &healthy), IndexState::Online, "{tag}");
    let after = generation_rows(&db.store_rows_for_test().unwrap(), &target);
    assert_eq!(after, before, "{tag}");
}

/// The record names a generation that has no catalog row.
fn missing_catalog_row(path: &Path, target: &Target) {
    edit(path, |db| {
        let read = db.snapshot_read().unwrap();
        let mut record = read.index_job(target.job.get()).unwrap().unwrap();
        record.index_id = IndexId(999);
        record.generation = Generation(999);
        drop(read);
        let w = db.begin_write().unwrap();
        w.set_index_job(target.job, &record).unwrap();
        w.commit().unwrap();
    });
}

#[test]
fn a_missing_catalog_row_is_one_jobs_error() {
    // The rows the record named stay: the report's code is all that changes.
    skipped(
        "dr-missing-row",
        Work::Build,
        missing_catalog_row,
        ErrorCode::Corruption,
        None,
    );
}

#[test]
fn a_label_index_key_of_the_wrong_length_is_one_jobs_error() {
    let damage: Damage = |path, _| {
        // Thirteen bytes, sorting after the real nodes.
        let key = [&1u32.to_be_bytes()[..], &999_999u64.to_be_bytes(), &[0]].concat();
        plant(path, "label_index", &key, &[]);
    };
    skipped(
        "dr-label-key",
        Work::Build,
        damage,
        ErrorCode::Corruption,
        None,
    );
}

/// An entry key that ends before its node id.
fn short_property_key(path: &Path, target: &Target) {
    edit(path, |db| {
        let w = db.begin_write().unwrap();
        w.prop_index_insert(target.index, target.generation, &[], target.nodes[0])
            .unwrap();
        w.commit().unwrap();
    });
}

#[test]
fn a_short_property_index_key_is_one_jobs_error() {
    skipped(
        "dr-prop-key",
        Work::Cleanup,
        short_property_key,
        ErrorCode::Corruption,
        None,
    );
}

#[test]
fn a_node_the_label_index_names_but_nodes_lacks_is_one_jobs_error() {
    // Sorts after the real nodes, so their entries are staged by the time it is met.
    let damage: Damage = |path, _| {
        let key = [&1u32.to_be_bytes()[..], &999_999u64.to_be_bytes()].concat();
        plant(path, "label_index", &key, &[]);
    };
    skipped(
        "dr-missing-node",
        Work::Build,
        damage,
        ErrorCode::NodeNotFound,
        None,
    );
}

#[test]
fn a_catalog_row_naming_an_absent_job_record_is_one_jobs_error() {
    let damage: Damage = |path, target| {
        edit(path, |db| {
            let (index, generation) = (target.index, target.generation);
            let read = db.snapshot_read().unwrap();
            let mut row = read
                .index_catalog(index.get(), generation.get())
                .unwrap()
                .unwrap();
            row.job_id = Some(IndexJobId(999));
            drop(read);
            let w = db.begin_write().unwrap();
            w.set_index_catalog(index, generation, &row).unwrap();
            w.commit().unwrap();
        });
    };
    skipped(
        "dr-absent-record",
        Work::Build,
        damage,
        ErrorCode::IndexJobNotFound,
        Some(999),
    );
}

fn maximal_entry_count(path: &Path, target: &Target) {
    let key = target.catalog_key();
    plant(
        path,
        "stat_index_entry_count",
        &key,
        &u64::MAX.to_be_bytes(),
    );
}

#[test]
fn an_entry_count_at_its_maximum_is_one_jobs_error() {
    skipped(
        "dr-count-max",
        Work::Build,
        maximal_entry_count,
        ErrorCode::CapacityError,
        None,
    );
}

fn unreadable_node(path: &Path, target: &Target) {
    // The last node, so the entries of the others are staged by the time it is met.
    let node = target.nodes[target.nodes.len() - 1];
    plant(path, "nodes", &node.0.to_be_bytes(), &[0xff]);
}

#[test]
fn an_unreadable_node_record_is_one_jobs_error() {
    skipped(
        "dr-node",
        Work::Build,
        unreadable_node,
        ErrorCode::CodecError,
        None,
    );
}

/// The count of the last node's value, which the build has yet to add.
fn value_count_row(path: &Path, target: &Target, value: &[u8]) {
    let order = order_key::encode(&Value::Int(NODES - 1)).unwrap();
    let key = [target.catalog_key(), order].concat();
    plant(path, "stat_index_value_count", &key, value);
}

#[test]
fn a_damaged_value_count_is_one_jobs_error() {
    let zero: Damage = |path, target| value_count_row(path, target, &[0; 8]);
    let short: Damage = |path, target| value_count_row(path, target, &[1; 7]);
    for (tag, damage) in [("dr-zero-value", zero), ("dr-short-value", short)] {
        skipped(tag, Work::Build, damage, ErrorCode::Corruption, None);
    }
}

fn short_entry_count(path: &Path, target: &Target) {
    let key = target.catalog_key();
    plant(path, "stat_index_entry_count", &key, &[1, 2, 3]);
}

#[test]
fn an_unreadable_entry_count_is_one_jobs_error_when_entries_are_added() {
    skipped(
        "dr-count-insert",
        Work::Build,
        short_entry_count,
        ErrorCode::CodecError,
        None,
    );
}

#[test]
fn an_unreadable_entry_count_is_one_jobs_error_when_entries_are_removed() {
    skipped(
        "dr-count-remove",
        Work::Cleanup,
        short_entry_count,
        ErrorCode::CodecError,
        None,
    );
}

#[test]
fn an_unreadable_job_record_does_not_stop_the_jobs_behind_it() {
    // No history kept, so that pruning reads the records.
    let (owned, (job, healthy)) = damaged_store(
        "dr-record",
        history(0),
        |db| (build(db, 1).0, build_target(db, 2)),
        |path, (job, _)| plant(path, "index_jobs", &job.get().to_be_bytes(), &[0xff; 3]),
    );
    let db = owned.handle();

    let mut scheduler = first_tick(db);
    let report = scheduler.failures();
    scheduler.stop();

    // Met once as the job's own record and once as a record pruning leaves alone.
    assert_eq!(report.entries.len(), 2, "{report:?}");
    assert_eq!(
        report.entries[0],
        job_failure(job, ErrorCode::CodecError, 1)
    );
    let record = job_record_row(job);
    assert_eq!(
        reported_record(&report.entries[1]),
        (record, 4, ErrorCode::CodecError, 1)
    );
    assert_eq!(report.ended_by, None);
    assert_eq!(state(db, &healthy), IndexState::Online);
}

#[test]
fn a_damaged_cleanup_stops_neither_the_other_jobs_nor_history_pruning() {
    let seed = |db: &Database| {
        let mut finished = Vec::new();
        for label in [10, 11, 12] {
            let (job, _) = build(db, label);
            run_within(db, job, 100, 2);
            finished.push(job);
        }
        let (built, nodes) = build(db, 1);
        run_within(db, built, 100, 2);
        finished.push(built);
        let cleanup = db.drop_index(LabelId(1), PROP).unwrap();
        let target = Target::new(db, 1, cleanup, nodes);
        (finished, target, build_target(db, 2))
    };
    let (owned, (finished, target, healthy)) =
        damaged_store("dr-cleanup", history(1), seed, |path, (_, target, _)| {
            short_property_key(path, target)
        });
    let db = owned.handle();
    let before = generation_rows(&db.store_rows_for_test().unwrap(), &target);
    for &job in &finished {
        assert!(status(db, job).is_some(), "{job:?}");
    }

    let mut scheduler = first_tick(db);
    let report = scheduler.failures();
    scheduler.stop();

    assert_eq!(
        report.entries,
        [job_failure(target.job, ErrorCode::Corruption, 1)]
    );
    assert_eq!(report.ended_by, None);
    assert_eq!(state(db, &healthy), IndexState::Online);
    assert_eq!(status(db, healthy.job), Some(JobStatus::Online));
    assert_eq!(status(db, target.job), Some(JobStatus::Dropping));
    for &job in &finished {
        assert_eq!(status(db, job), None, "{job:?} was not pruned");
    }
    let after = generation_rows(&db.store_rows_for_test().unwrap(), &target);
    assert_eq!(after, before);
}

#[test]
fn the_report_holds_sixteen_jobs_counts_each_tick_once_and_says_it_left_some_out() {
    let (owned, (targets, healthy)) = damaged_store(
        "dr-bound",
        WriteLimits::default(),
        |db| {
            let targets: Vec<Target> = (1..=20).map(|label| build_target(db, label)).collect();
            (targets, build_target(db, 21))
        },
        |path, (targets, _)| {
            for target in targets {
                missing_catalog_row(path, target);
            }
        },
    );
    let db = owned.handle();
    let first_sixteen: Vec<u32> = targets[..16].iter().map(|t| t.job.get()).collect();

    let mut scheduler = first_tick(db);
    for tick in 1..=3u32 {
        assert!(wait_until_within(STOP, || {
            scheduler.consecutive_failures() == u64::from(tick)
        }));
        let report = scheduler.failures();
        assert!(report.truncated, "tick {tick}");
        assert_eq!(report.ended_by, None);
        let mut jobs: Vec<u32> = report.entries.iter().map(job_of).collect();
        jobs.sort_unstable();
        assert_eq!(jobs, first_sixteen, "tick {tick}");
        for failure in &report.entries {
            assert_eq!(failure.code, ErrorCode::Corruption);
            assert_eq!(failure.consecutive, tick, "{failure:?}");
        }
        if tick < 3 {
            scheduler.wake();
        }
    }
    scheduler.stop();
    assert_eq!(state(db, &healthy), IndexState::Online);
}

/// A job over the write limit, met after a damaged one in the same batch, makes the sweep retry
/// with a smaller batch, which meets the damaged job a second time in the tick.
#[test]
fn a_skipped_job_met_again_by_a_retried_batch_is_counted_once() {
    let seed = |db: &Database| {
        let damaged = build_target(db, 1);
        let long = |i| Value::Str(format!("{i}{}", "k".repeat(2000)));
        let (big, _) = build_over(db, 2, (0..NODES).map(long).collect());
        (damaged, big, build_target(db, 3))
    };
    let tight = limits(segment_support::DEFAULT_MUTATIONS, 1500);
    let (owned, (damaged, big, healthy)) =
        damaged_store("dr-squeeze", tight, seed, |path, (damaged, _, _)| {
            missing_catalog_row(path, damaged)
        });
    let damaged = damaged.job;
    let db = owned.handle();
    let expected = |consecutive| {
        [
            job_failure(damaged, ErrorCode::Corruption, consecutive),
            job_failure(big, ErrorCode::WriteTooLarge, consecutive),
        ]
    };

    let mut scheduler = first_tick(db);
    assert_eq!(scheduler.failures().entries, expected(1));
    // The damaged and the big job twice each, as the squeeze retries them, then the healthy one.
    assert_eq!(scheduler.segments_started(), 5);
    assert_eq!(state(db, &healthy), IndexState::Online);
    scheduler.deliver_post_commit_wake_for_test(7);
    assert!(wait_until_within(STOP, || {
        scheduler.consecutive_failures() == 2
    }));
    assert_eq!(scheduler.failures().entries, expected(2));
    assert_eq!(scheduler.completed_post_commit_wake(), 0);
    assert_eq!(scheduler.idle_waits(), 0);
    scheduler.stop();
    assert_eq!(status(db, big), Some(JobStatus::Building));
}

/// The catalog rows whose key `keep` accepts, as stored.
fn catalog_rows(db: &Database, keep: impl Fn(&[u8]) -> bool) -> Vec<(Vec<u8>, Vec<u8>)> {
    let rows = db.store_rows_for_test().unwrap();
    let catalog = family(&rows, "index_catalog").iter();
    catalog.filter(|(key, _)| keep(key)).cloned().collect()
}

/// A build that fails, leaving a `Failed` generation for the scheduler to retire.
fn failed_target(db: &Database, label: u32) -> Target {
    let (job, nodes) = build_over(db, label, vec![Value::Map(Default::default())]);
    run_within(db, job, 100, 2);
    Target::new(db, label, job, nodes)
}

/// The reported catalog rows as `(prefix, length, code, count)`, by key.
fn reported_rows(report: &SchedulerFailures) -> Vec<([u8; 8], usize, ErrorCode, u32)> {
    let mut rows: Vec<_> = report
        .entries
        .iter()
        .map(|failure| match failure.subject {
            FailureSubject::CatalogRow(row) => {
                (row.prefix, row.len, failure.code, failure.consecutive)
            }
            other => panic!("{other:?}"),
        })
        .collect();
    rows.sort_by_key(|row| (row.0, row.1));
    rows
}

#[test]
fn an_unreadable_catalog_row_is_left_and_reported_while_the_rest_is_done() {
    let seed = |db: &Database| {
        // First in the catalog, so that every scan meets it before the rows that matter.
        let damaged = build_target(db, 1);
        (damaged, build_target(db, 2), failed_target(db, 3))
    };
    let (owned, (damaged, healthy, failed)) = damaged_store(
        "dr-catalog-value",
        WriteLimits::default(),
        seed,
        |path, (damaged, _, _)| plant(path, "index_catalog", &damaged.catalog_key(), &[0xff]),
    );
    let db = owned.handle();
    let key: [u8; 8] = damaged.catalog_key().try_into().unwrap();
    let before = catalog_rows(db, |k| k == key);
    assert_eq!(before, [(key.to_vec(), vec![0xff])]);
    assert!(db.reclaim_failed_generations().is_err());

    let mut scheduler = first_tick(db);
    let report = scheduler.failures();
    assert_eq!(reported_rows(&report), [(key, 8, ErrorCode::CodecError, 1)]);
    assert_eq!(report.ended_by, None);
    scheduler.wake();
    assert!(wait_until_within(STOP, || {
        scheduler.consecutive_failures() == 2
    }));
    assert_eq!(
        reported_rows(&scheduler.failures()),
        [(key, 8, ErrorCode::CodecError, 2)]
    );
    scheduler.stop();

    assert_eq!(state(db, &healthy), IndexState::Online);
    // Retired and then cleaned up, which removes its row.
    let retired = failed.catalog_key();
    assert_eq!(catalog_rows(db, |k| k == retired), []);
    assert_eq!(catalog_rows(db, |k| k == key), before);
}

#[test]
fn the_public_calls_still_read_a_row_under_a_damaged_key_as_they_did() {
    let seed = |db: &Database| {
        let failed = failed_target(db, 1);
        let (finished, _) = build(db, 2);
        run_within(db, finished, 100, 2);
        (failed, finished)
    };
    let (owned, (failed, finished)) =
        damaged_store("dr-public-key", history(0), seed, |path, (failed, _)| {
            let row = raw_row(path, "index_catalog", &failed.catalog_key());
            plant(path, "index_catalog", &failed.catalog_key()[..4], &row);
        });
    let db = owned.handle();

    assert!(db.due_index_jobs().is_ok());
    assert!(db.reclaim_failed_generations().is_err());
    assert_eq!(db.prune_index_job_history().unwrap(), 1);
    assert_eq!(status(db, finished), None);
    assert_eq!(status(db, failed.job), Some(JobStatus::Failed));
}

/// With no history to keep, pruning has to read every catalog row for the records it must not
/// delete, so the unreadable one keeps it from deleting any.
#[test]
fn an_unreadable_catalog_row_keeps_every_finished_job_record() {
    let seed = |db: &Database| {
        let damaged = build_target(db, 1);
        let (finished, _) = build(db, 2);
        run_within(db, finished, 100, 2);
        (damaged, finished, build_target(db, 3))
    };
    let (owned, (damaged, finished, healthy)) = damaged_store(
        "dr-catalog-history",
        history(0),
        seed,
        |path, (damaged, _, _)| plant(path, "index_catalog", &damaged.catalog_key(), &[0xff]),
    );
    let db = owned.handle();
    let key: [u8; 8] = damaged.catalog_key().try_into().unwrap();

    let mut scheduler = first_tick(db);
    let report = scheduler.failures();
    scheduler.stop();

    assert_eq!(report.ended_by, None);
    assert_eq!(reported_rows(&report), [(key, 8, ErrorCode::CodecError, 1)]);
    assert_eq!(state(db, &healthy), IndexState::Online);
    assert_eq!(status(db, finished), Some(JobStatus::Online));
    assert_eq!(status(db, healthy.job), Some(JobStatus::Online));
}

#[test]
fn damaged_catalog_keys_neither_end_the_walk_nor_stop_the_listing() {
    // The failed generation is retired and its row gone before discovery starts, so the walk fills
    // its batch with the first healthy row and has the damaged keys between it and the second.
    let seed = |db: &Database| {
        (
            failed_target(db, 1),
            build_target(db, 2),
            build_target(db, 3),
        )
    };
    let (owned, (failed, first, second)) = damaged_store(
        "dr-catalog-key",
        WriteLimits::default(),
        seed,
        |path, (failed, first, second)| {
            let row = raw_row(path, "index_catalog", &failed.catalog_key());
            // Four bytes, sorting just before the second row, holding a readable `Failed` row.
            plant(path, "index_catalog", &second.catalog_key()[..4], &row);
            // Nine bytes, both just after the first row and alike but for the last.
            for last in [0, 1] {
                let key = [&first.catalog_key()[..], &[last]].concat();
                plant(path, "index_catalog", &key, &[0xff]);
            }
        },
    );
    let db = owned.handle();
    let damaged = |key: &[u8]| key.len() != 8;
    let before = catalog_rows(db, damaged);
    assert_eq!(before.len(), 3);
    db.set_due_batch_capacity_for_test(1);
    let batches = db.due_batches_for_test();

    let mut scheduler = first_tick(db);
    let report = scheduler.failures();
    scheduler.stop();

    let mut short = [0; 8];
    short[..4].copy_from_slice(&second.catalog_key()[..4]);
    let long: [u8; 8] = first.catalog_key().try_into().unwrap();
    let mut expected = [
        (short, 4, ErrorCode::Corruption, 1),
        (long, 9, ErrorCode::Corruption, 1),
        (long, 9, ErrorCode::Corruption, 1),
    ];
    expected.sort_by_key(|row| (row.0, row.1));
    assert_eq!(reported_rows(&report), expected);
    assert_eq!(db.due_batches_for_test() - batches, 2);
    assert_eq!(state(db, &first), IndexState::Online);
    assert_eq!(state(db, &second), IndexState::Online);
    let retired = failed.catalog_key();
    assert_eq!(catalog_rows(db, |k| k == retired), []);
    assert_eq!(catalog_rows(db, damaged), before);
}

fn value_of(rows: &StoreRows, name: &str, key: &[u8]) -> Vec<u8> {
    let row = family(rows, name).iter().find(|(k, _)| k == key);
    row.unwrap_or_else(|| panic!("no row in {name}")).1.clone()
}

/// The record of a failed generation that reclamation cannot read.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Unreadable {
    JobRecord,
    Definition,
}

#[test]
fn a_failed_generation_with_an_unreadable_record_is_left_while_the_others_are_retired() {
    for what in [Unreadable::JobRecord, Unreadable::Definition] {
        let seed = |db: &Database| [1, 2, 3].map(|label| failed_target(db, label));
        let tag = format!("dr-reclaim-{what:?}").to_lowercase();
        let (owned, [_, damaged, _]) = damaged_store(
            &tag,
            WriteLimits::default(),
            seed,
            |path, targets| match what {
                Unreadable::JobRecord => {
                    let key = targets[1].job.get().to_be_bytes();
                    plant(path, "index_jobs", &key, &[0xff]);
                }
                Unreadable::Definition => {
                    // The definition of label 2's property, three bytes long instead of eight.
                    let key = [2u32.to_be_bytes(), PROP.0.to_be_bytes()].concat();
                    plant(path, "index_by_definition", &key, &[1, 2, 3]);
                }
            },
        );
        let db = owned.handle();
        let before = db.store_rows_for_test().unwrap();
        assert!(db.reclaim_failed_generations().is_err(), "{what:?}");
        assert_eq!(db.store_rows_for_test().unwrap(), before, "{what:?}");

        let mut scheduler = first_tick(db);
        let report = scheduler.failures();
        scheduler.stop();

        let expected = SchedulerFailure {
            subject: FailureSubject::Generation {
                index: damaged.index,
                generation: damaged.generation,
            },
            code: ErrorCode::CodecError,
            consecutive: 1,
        };
        assert_eq!(report.entries.first(), Some(&expected), "{what:?}");
        // Pruning reads every record, so it reports the damaged one too.
        let rest: Vec<_> = report.entries[1..].iter().map(reported_record).collect();
        let records: &[_] = match what {
            Unreadable::JobRecord => &[(job_record_row(damaged.job), 4, ErrorCode::CodecError, 1)],
            Unreadable::Definition => &[],
        };
        assert_eq!(rest, records, "{what:?}");
        assert_eq!(report.ended_by, None, "{what:?}");
        let after = db.store_rows_for_test().unwrap();
        let definition = [2u32.to_be_bytes(), PROP.0.to_be_bytes()].concat();
        let stored = |rows: &StoreRows| value_of(rows, "index_by_definition", &definition);
        assert_eq!(stored(&after), stored(&before), "{what:?}");
        // One cleanup job for each generation retired, and none for the one left.
        let next_job = |rows: &StoreRows| {
            let value = value_of(rows, "meta", b"next_index_job_id");
            u64::from_be_bytes(value.try_into().unwrap())
        };
        assert_eq!(next_job(&after), next_job(&before) + 2, "{what:?}");
        // The catalog rows left are the damaged generation's alone, and it is as it was.
        let kept = [(damaged.catalog_key(), ())];
        let catalog: Vec<_> = family(&after, "index_catalog")
            .iter()
            .map(|(key, _)| (key.clone(), ()))
            .collect();
        assert_eq!(catalog, kept, "{what:?}");
        assert_eq!(
            generation_rows(&after, &damaged),
            generation_rows(&before, &damaged),
            "{what:?}"
        );
    }
}

#[test]
fn a_damaged_job_id_counter_ends_reclamation_with_nothing_retired() {
    let seed = |db: &Database| [1, 2].map(|label| failed_target(db, label));
    let (owned, targets) = damaged_store(
        "dr-reclaim-counter",
        WriteLimits::default(),
        seed,
        |path, _| {
            plant(path, "meta", b"next_index_job_id", &[1]);
        },
    );
    let db = owned.handle();
    let before = db.store_rows_for_test().unwrap();

    let mut scheduler = first_tick(db);
    let report = scheduler.failures();
    scheduler.stop();

    assert_eq!(report.ended_by, Some(ErrorCode::Corruption));
    assert_eq!(report.entries, []);
    assert_eq!(db.store_rows_for_test().unwrap(), before);
    for target in &targets {
        assert_eq!(state(db, target), IndexState::Failed);
    }
}

/// Removes `key` of `family` from the closed store.
fn remove(path: &Path, family: &str, key: &[u8]) {
    let options = rocksdb::Options::default();
    let families = rocksdb::DB::list_cf(&options, path).unwrap();
    let db = rocksdb::DB::open_cf(&options, path, &families).unwrap();
    let handle = db.cf_handle(family).unwrap();
    db.delete_cf(&handle, key).unwrap();
}

/// The prefix a report gives the record of `job`.
fn job_record_row(job: IndexJobId) -> [u8; 8] {
    let mut prefix = [0; 8];
    prefix[..4].copy_from_slice(&job.get().to_be_bytes());
    prefix
}

/// A reported job record as `(prefix, length, code, count)`.
fn reported_record(failure: &SchedulerFailure) -> ([u8; 8], usize, ErrorCode, u32) {
    match failure.subject {
        FailureSubject::JobRecordRow(row) => {
            (row.prefix, row.len, failure.code, failure.consecutive)
        }
        other => panic!("{other:?}"),
    }
}

/// The keys of the job records left.
fn record_keys(db: &Database) -> Vec<Vec<u8>> {
    let rows = db.store_rows_for_test().unwrap();
    let records = family(&rows, "index_jobs");
    records.iter().map(|(key, _)| key.clone()).collect()
}

fn keys_of(jobs: &[IndexJobId]) -> Vec<Vec<u8>> {
    let mut keys: Vec<_> = jobs
        .iter()
        .map(|job| job.get().to_be_bytes().to_vec())
        .collect();
    keys.sort();
    keys
}

#[test]
fn a_failed_generation_with_an_unreadable_row_keeps_every_record_until_it_is_repaired() {
    // The record the unreadable row names may carry the generation's identity or any other: nothing
    // but the row says which record it is.
    for own_identity in [true, false] {
        let seed = |db: &Database| {
            let damaged = failed_target(db, 1);
            if !own_identity {
                let read = db.snapshot_read().unwrap();
                let mut record = read.index_job(damaged.job.get()).unwrap().unwrap();
                drop(read);
                record.index_id = IndexId(999);
                record.generation = Generation(999);
                let w = db.begin_write().unwrap();
                w.set_index_job(damaged.job, &record).unwrap();
                w.commit().unwrap();
            }
            let read = db.snapshot_read().unwrap();
            let row = read
                .index_catalog(damaged.index.get(), damaged.generation.get())
                .unwrap()
                .unwrap();
            drop(read);
            assert_eq!(row.state, IndexState::Failed);
            assert_eq!(row.job_id, Some(damaged.job));
            let built = build_target(db, 2);
            run_within(db, built.job, 100, 2);
            (damaged, row, built, build_target(db, 3))
        };
        let tag = format!("dr-held-{own_identity}");
        let (owned, (damaged, row, built, healthy)) =
            damaged_store(&tag, history(0), seed, |path, (damaged, ..)| {
                plant(path, "index_catalog", &damaged.catalog_key(), &[0xff]);
            });
        let db = owned.handle();
        let finished = built.job;
        let key: [u8; 8] = damaged.catalog_key().try_into().unwrap();
        let before = db.store_rows_for_test().unwrap();
        let records = |rows: &StoreRows| {
            [damaged.job, finished]
                .map(|job| value_of(rows, "index_jobs", &job.get().to_be_bytes()))
        };

        let mut scheduler = first_tick(db);
        let report = scheduler.failures();
        scheduler.stop();

        assert_eq!(report.ended_by, None, "{tag}");
        assert_eq!(
            reported_rows(&report),
            [(key, 8, ErrorCode::CodecError, 1)],
            "{tag}"
        );
        let all = keys_of(&[damaged.job, finished, healthy.job]);
        assert_eq!(record_keys(db), all, "{tag}");
        let after = db.store_rows_for_test().unwrap();
        assert_eq!(records(&after), records(&before), "{tag}");
        assert_eq!(value_of(&after, "index_catalog", &key), [0xff], "{tag}");
        assert_eq!(state(db, &healthy), IndexState::Online, "{tag}");

        let w = db.begin_write().unwrap();
        w.set_index_catalog(damaged.index, damaged.generation, &row)
            .unwrap();
        w.commit().unwrap();
        let mut scheduler = Scheduler::spawn(db, parked());
        assert!(
            wait_until_within(STOP, || record_keys(db).is_empty()),
            "{tag}: {:?}",
            scheduler.failures()
        );
        scheduler.stop();

        assert_eq!(scheduler.failures().entries, [], "{tag}");
        let rows = db.store_rows_for_test().unwrap();
        let catalog: Vec<_> = family(&rows, "index_catalog")
            .iter()
            .map(|(key, _)| key.clone())
            .collect();
        assert_eq!(
            catalog,
            [built.catalog_key(), healthy.catalog_key()],
            "{tag}"
        );
    }
}

#[test]
fn a_failed_row_under_a_damaged_key_still_keeps_its_record() {
    let seed = |db: &Database| {
        let damaged = failed_target(db, 1);
        let (finished, _) = build(db, 2);
        run_within(db, finished, 100, 2);
        (damaged, finished, build_target(db, 3))
    };
    let (owned, (damaged, finished, healthy)) =
        damaged_store("dr-held-key", history(0), seed, |path, (damaged, _, _)| {
            let key = damaged.catalog_key();
            let row = raw_row(path, "index_catalog", &key);
            remove(path, "index_catalog", &key);
            plant(path, "index_catalog", &key[..4], &row);
        });
    let db = owned.handle();
    let before = db.store_rows_for_test().unwrap();
    let record = damaged.job.get().to_be_bytes();
    assert!(status(db, finished).is_some());

    let mut scheduler = first_tick(db);
    let report = scheduler.failures();
    scheduler.stop();

    assert_eq!(report.ended_by, None);
    assert_eq!(state(db, &healthy), IndexState::Online);
    assert_eq!(record_keys(db), keys_of(&[damaged.job]));
    let after = db.store_rows_for_test().unwrap();
    assert_eq!(
        value_of(&after, "index_jobs", &record),
        value_of(&before, "index_jobs", &record)
    );
}

#[test]
fn records_pruning_cannot_use_are_left_and_not_counted() {
    const UNREADABLE: u32 = 100;
    const SHORT: [u8; 3] = [0, 0, 1];
    let seed = |db: &Database| {
        [1, 2, 3].map(|label| {
            let (job, _) = build(db, label);
            run_within(db, job, 100, 2);
            job
        })
    };
    let (owned, [first, second, last]) =
        damaged_store("dr-prune-records", history(1), seed, |path, jobs| {
            let finished = raw_row(path, "index_jobs", &jobs[0].get().to_be_bytes());
            plant(path, "index_jobs", &SHORT, &finished);
            plant(path, "index_jobs", &UNREADABLE.to_be_bytes(), &[0xff]);
        });
    let db = owned.handle();
    let before = db.store_rows_for_test().unwrap();
    assert!(db.prune_index_job_history().is_err());
    assert_eq!(db.store_rows_for_test().unwrap(), before);
    for job in [first, second, last] {
        assert!(status(db, job).is_some(), "{job:?}");
    }

    let mut scheduler = first_tick(db);
    let report = scheduler.failures();
    scheduler.stop();

    assert_eq!(report.ended_by, None);
    let mut reported: Vec<_> = report.entries.iter().map(reported_record).collect();
    reported.sort_by_key(|record| record.1);
    assert_eq!(
        reported,
        [
            ([0, 0, 1, 0, 0, 0, 0, 0], 3, ErrorCode::Corruption, 1),
            (
                job_record_row(IndexJobId(UNREADABLE)),
                4,
                ErrorCode::CodecError,
                1
            ),
        ]
    );
    let mut left = keys_of(&[last, IndexJobId(UNREADABLE)]);
    left.push(SHORT.to_vec());
    left.sort();
    assert_eq!(record_keys(db), left);
}

#[test]
fn the_public_pruning_within_the_cap_still_ignores_a_damaged_key() {
    let seed = |db: &Database| {
        let (job, _) = build(db, 1);
        run_within(db, job, 100, 2);
        job
    };
    let (owned, _) = damaged_store("dr-prune-within", history(10), seed, |path, job| {
        let finished = raw_row(path, "index_jobs", &job.get().to_be_bytes());
        plant(path, "index_jobs", &[0, 0, 1], &finished);
    });
    let db = owned.handle();
    let before = db.store_rows_for_test().unwrap();

    assert_eq!(db.prune_index_job_history().unwrap(), 0);

    assert_eq!(db.store_rows_for_test().unwrap(), before);
}

/// Shows what the scheduler does today with a build that meets a damaged node, over many ticks: it
/// retries with back-off and the job never ends. It stays `Building` with no error and no progress
/// until `DROP INDEX` cancels it, and the same index created again does the same. This records current behaviour; it does not say it is the wanted
/// behaviour.
#[test]
fn a_build_over_a_damaged_node_is_retried_and_never_ends() {
    let missing: Damage = |path, _| {
        let key = [&1u32.to_be_bytes()[..], &999_999u64.to_be_bytes()].concat();
        plant(path, "label_index", &key, &[]);
    };
    for (tag, damage, code) in [
        ("dr-retry-missing", missing, ErrorCode::NodeNotFound),
        (
            "dr-retry-unreadable",
            unreadable_node as Damage,
            ErrorCode::CodecError,
        ),
    ] {
        let seed = |db: &Database| (build_target(db, 1), build_target(db, 2));
        let (owned, (target, healthy)) =
            damaged_store(tag, WriteLimits::default(), seed, |path, t| {
                damage(path, &t.0)
            });
        let db = owned.handle();
        let config = SchedulerConfig {
            base_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(8),
            ..parked()
        };
        let mut scheduler = Scheduler::spawn(db, config);
        assert!(
            wait_until_within(STOP, || scheduler.consecutive_failures() >= 8),
            "{tag}: the ticks did not keep failing: {:?}",
            scheduler.failures()
        );

        assert!(scheduler.observation().backoff_at_ceiling, "{tag}");
        let report = scheduler.failures();
        assert_eq!(report.ended_by, None, "{tag}");
        assert_eq!(report.entries.len(), 1, "{tag}");
        assert_eq!(report.entries[0].subject, FailureSubject::Job(target.job));
        assert_eq!(report.entries[0].code, code, "{tag}");

        // What a client can read about the job says nothing is wrong.
        let record = db
            .snapshot_read()
            .unwrap()
            .index_job(target.job.get())
            .unwrap()
            .unwrap();
        assert_eq!(record.status, JobStatus::Building, "{tag}");
        assert_eq!(record.error, None, "{tag}");
        assert_eq!(record.progress, None, "{tag}");
        assert_eq!(state(db, &target), IndexState::Building, "{tag}");

        // The other build finished, and a foreground writer still gets the lane.
        assert_eq!(state(db, &healthy), IndexState::Online, "{tag}");
        lane_is_free(db);

        // `DROP INDEX` ends the job, and the worker then stops within the bound.
        db.drop_index(LabelId(1), PROP).unwrap();
        assert_eq!(status(db, target.job), Some(JobStatus::Cancelled), "{tag}");
        assert!(
            wait_until_within(STOP, || scheduler.consecutive_failures() == 0),
            "{tag}: the ticks still fail after the drop: {:?}",
            scheduler.failures()
        );

        // The same index created again meets the same damage.
        let again = db.create_index(LabelId(1), PROP).unwrap();
        assert!(
            wait_until_within(STOP, || scheduler.consecutive_failures() >= 2),
            "{tag}: the new build did not fail: {:?}",
            scheduler.failures()
        );
        let report = scheduler.failures();
        assert_eq!(
            report.entries[0].subject,
            FailureSubject::Job(again),
            "{tag}"
        );
        assert_eq!(report.entries[0].code, code, "{tag}");
        assert_eq!(status(db, again), Some(JobStatus::Building), "{tag}");
        scheduler.stop();
    }
}

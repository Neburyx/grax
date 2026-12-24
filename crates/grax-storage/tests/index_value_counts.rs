//! The stored entry count of each indexed value: it matches the index entries after every write, a
//! damaged count refuses an ordinary write and does not stop cleanup, and it travels with the store.

use std::collections::BTreeMap;
use std::path::Path;

use grax_core::{LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{
    copy_database, destroy_database, order_key, Database, Generation, IndexId, IndexJobId,
    LayoutFinding, SegmentOutcome, StorageError, StorageHealthState, WriteLimits,
};
use grax_testkit::TemporaryDatabaseTarget;

const LABEL: LabelId = LabelId(1);
const PROP: PropKeyId = PropKeyId(1);
const COUNTS: &str = "stat_index_value_count";

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;
/// A damage case: its name, what the count row is left as, and the writes that must refuse it.
type Case<'a> = (&'a str, Option<&'a [u8]>, [Op; 2]);
type Op = fn(&Database, &[NodeId]) -> Result<(), StorageError>;
type RawRows = Vec<(Box<[u8]>, Box<[u8]>)>;

fn family(db: &Database, name: &str) -> Rows {
    let rows = db.store_rows_for_test().unwrap();
    let found = rows.into_iter().find(|(family, _)| *family == name);
    found.unwrap().1.into_iter().collect()
}

fn counted(counts: BTreeMap<Vec<u8>, u64>) -> Rows {
    let bytes = |(key, count): (Vec<u8>, u64)| (key, count.to_be_bytes().to_vec());
    counts.into_iter().map(bytes).collect()
}

/// Requires the value counts and both totals to be exactly those of the index entries. An entry key
/// is index, generation (the first eight bytes), the value, then an eight-byte node id.
fn assert_counts(db: &Database, at: &str) {
    let mut values = BTreeMap::new();
    for key in family(db, "prop_index").into_keys() {
        *values.entry(key[..key.len() - 8].to_vec()).or_insert(0) += 1;
    }
    let (mut entries, mut distinct) = (BTreeMap::new(), BTreeMap::new());
    for (key, count) in &values {
        *entries.entry(key[..8].to_vec()).or_insert(0) += count;
        *distinct.entry(key[..8].to_vec()).or_insert(0) += 1;
    }
    assert_eq!(family(db, COUNTS), counted(values), "{at}: value counts");
    let total = family(db, "stat_index_entry_count");
    assert_eq!(total, counted(entries), "{at}: entry counts");
    let total = family(db, "stat_index_distinct_count");
    assert_eq!(total, counted(distinct), "{at}: distinct counts");
}

fn props(value: i64) -> PropMap {
    PropMap::from([(PROP, Value::Int(value))])
}

fn node(db: &Database, value: i64) -> NodeId {
    db.create_node(vec![LABEL], props(value)).unwrap()
}

/// Runs `job` in segments of `size`, checking the counts after each.
fn run(db: &Database, job: IndexJobId, size: u64) {
    for _ in 0..200 {
        let outcome = db.run_index_job_segment(job, size).unwrap();
        assert_counts(db, "after a segment");
        if outcome != SegmentOutcome::Progressed {
            return;
        }
    }
    panic!("job {job:?} did not finish");
}

/// A store at `target` with one node for each of `values` and an online index over them.
fn indexed(target: &TemporaryDatabaseTarget, values: &[i64]) -> (Database, Vec<NodeId>) {
    let db = Database::create(target.path()).unwrap();
    let nodes = values.iter().map(|value| node(&db, *value)).collect();
    let job = db.create_index(LABEL, PROP).unwrap();
    run(&db, job, 512);
    (db, nodes)
}

fn target(tag: &str) -> TemporaryDatabaseTarget {
    TemporaryDatabaseTarget::reserve(tag).unwrap()
}

#[test]
fn value_rows_equal_a_recount_after_every_write_path() {
    let mut target = target("value-paths");
    let (db, nodes) = indexed(&target, &[1, 1, 2, 3, 4]);

    let added = node(&db, 1);
    assert_counts(&db, "a repeated value");
    db.set_node_prop(added, PROP, Value::Int(2)).unwrap();
    assert_counts(&db, "a changed value");
    db.remove_label(nodes[0], LABEL).unwrap();
    assert_counts(&db, "a removed label");
    db.add_label(nodes[0], LABEL).unwrap();
    assert_counts(&db, "a returned label");
    db.remove_node_prop(nodes[1], PROP).unwrap();
    assert_counts(&db, "a removed property");
    db.delete_node(nodes[2]).unwrap();
    assert_counts(&db, "a deleted node");

    let write = db.begin_write().unwrap();
    write
        .create_edge(nodes[3], nodes[4], RelTypeId(1), PropMap::new())
        .unwrap();
    write.detach_delete(nodes[3]).unwrap();
    write.commit().unwrap();
    assert_counts(&db, "a detach delete");

    let write = db.begin_write().unwrap();
    write
        .ingest(|batch| {
            for value in [7, 7, 7, 8] {
                batch.create_node(vec![LABEL], props(value))?;
            }
            Ok(())
        })
        .unwrap();
    write.commit().unwrap();
    assert_counts(&db, "a bulk ingest");

    let write = db.begin_write().unwrap();
    let first = write.create_node(vec![LABEL], props(5)).unwrap();
    write.create_node(vec![LABEL], props(5)).unwrap();
    write.set_node_prop(first, PROP, Value::Int(6)).unwrap();
    write.set_node_prop(first, PROP, Value::Int(5)).unwrap();
    let gone = write.create_node(vec![LABEL], props(9)).unwrap();
    write.delete_node(gone).unwrap();
    write.commit().unwrap();
    assert_counts(&db, "several changes in one transaction");

    let before = family(&db, COUNTS);
    let write = db.begin_write().unwrap();
    write.create_node(vec![LABEL], props(5)).unwrap();
    drop(write);
    assert_eq!(family(&db, COUNTS), before, "an abandoned transaction");
    drop(db);

    let limits = WriteLimits {
        max_write_mutations: 40,
        ..WriteLimits::default()
    };
    let db = Database::open_with_limits(target.path(), limits).unwrap();
    let write = db.begin_write().unwrap();
    let refused = (0..40).any(|_| write.create_node(vec![LABEL], props(5)).is_err());
    assert!(refused, "the transaction was not poisoned");
    assert!(write.commit().is_err());
    assert_eq!(family(&db, COUNTS), before, "a poisoned transaction");
    assert_counts(&db, "at the end");
    drop(db);
    target.cleanup().unwrap();
}

/// A node whose value cannot be indexed, which fails a build that reaches it.
fn unindexable(db: &Database) {
    let props = PropMap::from([(PROP, Value::Map(BTreeMap::new()))]);
    db.create_node(vec![LABEL], props).unwrap();
}

/// Builds an index over `values` that fails after them, leaving their entries.
fn failed_build(target: &TemporaryDatabaseTarget, values: &[i64]) -> Database {
    let db = Database::create(target.path()).unwrap();
    for value in values {
        node(&db, *value);
    }
    unindexable(&db);
    let job = db.create_index(LABEL, PROP).unwrap();
    run(&db, job, 1);
    assert_eq!(family(&db, "prop_index").len(), values.len());
    db
}

fn assert_no_index_rows(db: &Database) {
    for name in [
        "prop_index",
        COUNTS,
        "stat_index_entry_count",
        "stat_index_distinct_count",
    ] {
        assert_eq!(family(db, name), Rows::new(), "{name}");
    }
}

#[test]
fn value_rows_equal_a_recount_between_build_and_cleanup_segments() {
    let mut dropped = target("value-segments-drop");
    let db = Database::create(dropped.path()).unwrap();
    let nodes: Vec<NodeId> = [1, 1, 1, 2, 3, 3].map(|value| node(&db, value)).into();
    let job = db.create_index(LABEL, PROP).unwrap();
    assert_eq!(
        db.run_index_job_segment(job, 1).unwrap(),
        SegmentOutcome::Progressed
    );
    assert_counts(&db, "one node built");
    // While building, the write path and the backfill each meet entries the other already wrote.
    node(&db, 1);
    assert_counts(&db, "a node created during the build");
    // The second node, which the build has not reached: from one counted value to another.
    db.set_node_prop(nodes[1], PROP, Value::Int(2)).unwrap();
    assert_counts(&db, "a node changed during the build");
    run(&db, job, 1);
    assert_eq!(family(&db, COUNTS).len(), 3);
    let job = db.drop_index(LABEL, PROP).unwrap();
    run(&db, job, 1);
    assert_no_index_rows(&db);
    drop(db);

    let mut failed = target("value-segments-failed");
    let db = failed_build(&failed, &[1, 1, 2]);
    for job in db.reclaim_failed_generations().unwrap() {
        run(&db, job, 1);
    }
    assert_no_index_rows(&db);
    drop(db);
    dropped.cleanup().unwrap();
    failed.cleanup().unwrap();
}

/// Runs `edit` on a family of the closed store, bypassing the storage layer.
fn natively<T>(path: &Path, edit: impl FnOnce(&mut rocksdb::DB) -> T) -> T {
    let options = rocksdb::Options::default();
    let families = rocksdb::DB::list_cf(&options, path).unwrap();
    let mut db = rocksdb::DB::open_cf(&options, path, &families).unwrap();
    edit(&mut db)
}

/// The count row of `value` in the first index, after `damage`: `None` removes it.
fn damaged(db: Database, path: &Path, value: i64, damage: Option<&[u8]>) -> Database {
    let order = order_key::encode(&Value::Int(value)).unwrap();
    let found = family(&db, COUNTS)
        .into_keys()
        .find(|key| key[8..] == order[..])
        .expect("the value has a count row");
    drop(db);
    natively(path, |raw| {
        let counts = raw.cf_handle(COUNTS).unwrap();
        match damage {
            Some(bytes) => raw.put_cf(&counts, &found, bytes).unwrap(),
            None => raw.delete_cf(&counts, &found).unwrap(),
        }
    });
    Database::open(path).unwrap()
}

const ZERO: &[u8] = &[0; 8];
const SHORT: &[u8] = &[1; 7];

#[test]
fn a_bad_value_row_refuses_an_ordinary_write_and_the_store_stays_healthy() {
    let delete: Op = |db, nodes| db.delete_node(nodes[0]).map(drop);
    let change: Op = |db, nodes| db.set_node_prop(nodes[0], PROP, Value::Int(5));
    let add: Op = |db, _| db.create_node(vec![LABEL], props(1)).map(drop);
    let join: Op = |db, nodes| db.set_node_prop(nodes[1], PROP, Value::Int(1));
    let full = u64::MAX.to_be_bytes();
    let cases: [Case; 6] = [
        ("remove, missing", None, [delete, change]),
        ("remove, zero", Some(ZERO), [delete, change]),
        ("remove, short", Some(SHORT), [delete, change]),
        ("add, zero", Some(ZERO), [add, join]),
        ("add, short", Some(SHORT), [add, join]),
        ("add, full", Some(&full), [add, join]),
    ];
    for (case, damage, ops) in cases {
        let mut target = target("value-damaged");
        let (db, nodes) = indexed(&target, &[1, 2, 9]);
        let db = damaged(db, target.path(), 1, damage);
        let rows = db.store_rows_for_test().unwrap();
        for op in ops {
            let refused = op(&db, &nodes);
            assert!(
                matches!(&refused, Err(StorageError::Corrupt(text)) if text.starts_with(COUNTS)),
                "{case}: {refused:?}"
            );
            assert_eq!(db.store_rows_for_test().unwrap(), rows, "{case}");
        }
        assert_eq!(db.storage_health().state, StorageHealthState::Healthy);
        db.create_node(vec![], PropMap::new()).unwrap();
        db.set_node_prop(nodes[2], PROP, Value::Int(10)).unwrap();
        drop(db);
        target.cleanup().unwrap();
    }
}

/// The first index's total of different values.
fn distinct(db: &Database) -> Vec<u64> {
    let rows = family(db, "stat_index_distinct_count").into_values();
    rows.map(|row| u64::from_be_bytes(row.try_into().unwrap()))
        .collect()
}

#[test]
fn a_lost_row_leaves_the_counts_wrong_until_the_index_is_dropped_and_created() {
    let mut target = target("value-lost");
    let (db, nodes) = indexed(&target, &[1, 1]);
    let db = damaged(db, target.path(), 1, None);
    assert_eq!(distinct(&db), [1]);

    // The value counts from one again, and is taken for a new one.
    node(&db, 1);
    let counts: Vec<Vec<u8>> = family(&db, COUNTS).into_values().collect();
    assert_eq!(counts, [1u64.to_be_bytes().to_vec()]);
    assert_eq!(distinct(&db), [2]);
    // One removal uses up the count; the next finds none.
    db.delete_node(nodes[0]).unwrap();
    let refused = db.delete_node(nodes[1]);
    assert!(
        matches!(&refused, Err(StorageError::Corrupt(text)) if text.starts_with(COUNTS)),
        "{refused:?}"
    );

    run(&db, db.drop_index(LABEL, PROP).unwrap(), 512);
    let job = db.create_index(LABEL, PROP).unwrap();
    run(&db, job, 512);
    assert_counts(&db, "a rebuilt index");
    assert_eq!(distinct(&db), [1]);
    db.delete_node(nodes[1]).unwrap();
    assert_counts(&db, "a removal after the rebuild");
    drop(db);
    target.cleanup().unwrap();
}

#[test]
fn drop_index_and_reclaim_finish_over_bad_value_rows() {
    for damage in [None, Some(ZERO), Some(SHORT)] {
        for (size, reclaim) in [(1, false), (512, false), (1, true), (512, true)] {
            let mut target = target("value-cleanup");
            let db = if reclaim {
                failed_build(&target, &[1, 1, 1, 2])
            } else {
                indexed(&target, &[1, 1, 1, 2]).0
            };
            let db = damaged(db, target.path(), 1, damage);
            let jobs = if reclaim {
                db.reclaim_failed_generations().unwrap()
            } else {
                vec![db.drop_index(LABEL, PROP).unwrap()]
            };
            assert_eq!(jobs.len(), 1);
            if size == 1 {
                // The entry over the bad row goes first and leaves the total as it was.
                let total = distinct(&db);
                db.run_index_job_segment(jobs[0], size).unwrap();
                assert_eq!(distinct(&db), total, "{damage:?} {reclaim}");
            }
            let finished = (0..20).any(|_| {
                db.run_index_job_segment(jobs[0], size).unwrap() == SegmentOutcome::Completed
            });
            assert!(finished, "{damage:?} {size} {reclaim}");
            assert_no_index_rows(&db);
            drop(db);
            target.cleanup().unwrap();
        }
    }
}

/// Every family of the closed store with its rows.
fn raw_rows(path: &Path) -> BTreeMap<String, RawRows> {
    let families = rocksdb::DB::list_cf(&rocksdb::Options::default(), path).unwrap();
    natively(path, |raw| {
        families
            .into_iter()
            .map(|name| {
                let handle = raw.cf_handle(&name).unwrap();
                let rows = raw.iterator_cf(&handle, rocksdb::IteratorMode::Start);
                (name, rows.map(Result::unwrap).collect())
            })
            .collect()
    })
}

#[test]
fn a_store_without_the_value_counts_is_refused_untouched() {
    let mut target = target("value-older");
    drop(Database::create(target.path()).unwrap());
    natively(target.path(), |raw| {
        raw.drop_cf(COUNTS).unwrap();
        let meta = raw.cf_handle("meta").unwrap();
        raw.put_cf(&meta, "schema_version", 4u64.to_be_bytes())
            .unwrap();
    });
    let before = raw_rows(target.path());

    match Database::open(target.path()).map(drop) {
        Err(StorageError::MigrationRequired { compatibility, .. }) => assert_eq!(
            compatibility.detected.layout,
            LayoutFinding::Missing {
                count: 1,
                first: COUNTS
            }
        ),
        other => panic!("{other:?}"),
    }
    assert!(destroy_database(target.path()).is_err());
    let mut copy = self::target("value-older-copy");
    assert!(copy_database(target.path(), copy.path()).is_err());
    assert!(!copy.path().exists());
    assert_eq!(raw_rows(target.path()), before);
    copy.cleanup().unwrap();
    std::fs::remove_dir_all(target.path()).unwrap();
    target.cleanup().unwrap();
}

#[test]
fn a_store_with_value_counts_backs_up_copies_and_destroys() {
    let mut source = target("value-carried");
    let mut backup = target("value-carried-backup");
    let mut copy = target("value-carried-copy");
    let (db, _) = indexed(&source, &[1, 1, 2]);
    let counts = family(&db, COUNTS);
    assert_eq!(counts.len(), 2);
    db.backup(backup.path()).unwrap();
    drop(db);
    copy_database(source.path(), copy.path()).unwrap();
    for path in [backup.path(), copy.path(), source.path()] {
        let db = Database::open(path).unwrap();
        assert_eq!(family(&db, COUNTS), counts);
        drop(db);
        destroy_database(path).unwrap();
        assert!(!path.exists());
    }
    source.cleanup().unwrap();
    backup.cleanup().unwrap();
    copy.cleanup().unwrap();
}

#[test]
fn the_space_report_counts_each_value_row_once() {
    let mut target = target("value-space");
    let (db, _) = indexed(&target, &[1, 1, 1, 2]);
    // An entry key: index, generation, the value, node. A count row is as long, key and value.
    let entry = 16 + order_key::encode(&Value::Int(1)).unwrap().len() as u64;
    let report = db.space_report_for_test().unwrap();
    assert_eq!(report.prop_index, 4 * entry + 2 * entry);
    drop(db);
    target.cleanup().unwrap();
}

/// Applies one raw index write in a store reopened under `limits`, returning whether it was admitted.
fn admitted(seed: &[u64], node: u64, remove: bool, mutations: u64, bytes: u64) -> bool {
    let mut target = target("value-charge");
    let order = order_key::encode(&Value::Int(1)).unwrap();
    let (index, generation) = (IndexId(0), Generation(0));
    let db = Database::create(target.path()).unwrap();
    for &seeded in seed {
        let write = db.begin_write().unwrap();
        write
            .prop_index_insert(index, generation, &order, NodeId(seeded))
            .unwrap();
        write.commit().unwrap();
    }
    drop(db);
    let limits = WriteLimits {
        max_write_mutations: mutations,
        max_write_bytes: bytes,
        ..WriteLimits::default()
    };
    let db = Database::open_with_limits(target.path(), limits).unwrap();
    let write = db.begin_write().unwrap();
    let result = if remove {
        write.prop_index_remove(index, generation, &order, NodeId(node))
    } else {
        write.prop_index_insert(index, generation, &order, NodeId(node))
    };
    drop(write);
    drop(db);
    target.cleanup().unwrap();
    match result {
        Ok(()) => true,
        Err(StorageError::WriteTooLarge { .. }) => false,
        Err(other) => panic!("{other:?}"),
    }
}

#[test]
fn an_index_entry_is_charged_for_its_value_row() {
    // An entry key: index, generation, the value, node. A count row is as long, key and value.
    let key = 16 + order_key::encode(&Value::Int(1)).unwrap().len() as u64;
    // Entry, count row and entry total; a value's first or last also the distinct total.
    let new = (4, 2 * key + 16);
    let repeat = (3, 2 * key + 8);
    for (case, seed, node, remove, (mutations, bytes)) in [
        ("first add", &[][..], 1, false, new),
        ("repeated add", &[1][..], 2, false, repeat),
        ("removal", &[1, 2][..], 2, true, repeat),
        ("last removal", &[1][..], 1, true, new),
    ] {
        assert!(admitted(seed, node, remove, mutations, bytes), "{case}");
        assert!(
            !admitted(seed, node, remove, mutations - 1, bytes),
            "{case}"
        );
        assert!(
            !admitted(seed, node, remove, mutations, bytes - 1),
            "{case}"
        );
    }
}

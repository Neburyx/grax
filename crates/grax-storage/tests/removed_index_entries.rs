//! What an index write or read skips when removed, not yet compacted entries lie near its value, counted
//! by the engine for the calling thread. No time is measured.
//!
//! Each case prints one row per size. A write is held to skipping at most [`FLAT`] removed entries
//! for each entry it works on. A `bounded` read is held to its bound; a `reported` one is printed
//! and not asserted: where it grows with the number of removed entries, that is a known gap.

use std::collections::BTreeSet;
use std::ops::Bound;
use std::path::{Path, PathBuf};

use grax_core::{LabelId, NodeId, PropKeyId, PropMap, Value};
use grax_storage::{
    order_key, tables, Database, Generation, IndexId, IndexJobId, IndexReadProduct as _,
    IndexState, JobStatus, SegmentOutcome, StorageError, WriteTxn,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use rocksdb::perf::{set_perf_stats, PerfStatsLevel};
use rocksdb::{PerfContext, PerfMetric};

const LABEL: LabelId = LabelId(1);
const LATER_LABEL: LabelId = LabelId(2);
const PROP: PropKeyId = PropKeyId(1);
/// Entries removed before the counted operation, doubling.
const SIZES: [i64; 3] = [1_000, 2_000, 4_000];
const SURVIVORS: i64 = 100;
/// Above every seeded value.
const TOP: i64 = 1_000_000_000;
/// The most removed entries a bounded row may skip for each entry it works on.
const FLAT: u64 = 2;

#[derive(Clone, Copy, Debug)]
enum Data {
    AllDifferent,
    Hundred,
    One,
}

impl Data {
    const ALL: [Data; 3] = [Data::AllDifferent, Data::Hundred, Data::One];

    fn value(self, position: i64) -> i64 {
        match self {
            Data::AllDifferent => position,
            Data::Hundred => position % 100,
            Data::One => 0,
        }
    }
}

/// Where the removed entries are when the operation runs.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Held {
    Tables,
    Memtable,
}

impl Held {
    const ALL: [Held; 2] = [Held::Tables, Held::Memtable];

    /// Flushes the removals just committed, or leaves them in the memtable.
    fn settle(self, db: &Database) {
        if self == Held::Tables {
            db.flush_for_test().unwrap();
        }
    }
}

fn cases() -> impl Iterator<Item = (Held, Data)> {
    Held::ALL
        .into_iter()
        .flat_map(|held| Data::ALL.map(|data| (held, data)))
}

struct Store {
    owned: OwnedTemporaryDatabase<Database>,
    path: PathBuf,
}

impl Drop for Store {
    fn drop(&mut self) {
        // Beside the database, in the directory the database's own cleanup expects to empty.
        let _ = std::fs::remove_dir_all(self.path.with_file_name("secondary"));
    }
}

impl Store {
    /// A store that never compacts on its own, so removed entries stay.
    fn new() -> Store {
        Store::open(|path| Database::create_uncompacted_for_test(path, true))
    }

    fn open(create: impl FnOnce(&Path) -> Result<Database, StorageError>) -> Store {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("removed_entries").unwrap(),
        );
        let mut path = PathBuf::new();
        let owned = OwnedTemporaryDatabase::create(&authority, |p| {
            path = p.to_path_buf();
            create(p)
        })
        .unwrap();
        Store { owned, path }
    }

    fn db(&self) -> &Database {
        self.owned.handle()
    }
}

/// The live entries an index must hold, in key order.
#[derive(Default)]
struct Model(BTreeSet<(i64, u64)>);

impl Model {
    fn check(&self, db: &Database, index: Index) {
        let expected: Vec<Vec<u8>> = self
            .0
            .iter()
            .map(|&(value, node)| index.key(value, node))
            .collect();
        let prefix = tables::k_gen(index.id.get(), index.generation.get());
        let found: Vec<Vec<u8>> = db
            .store_rows_for_test()
            .unwrap()
            .into_iter()
            .filter(|(family, _)| *family == "prop_index")
            .flat_map(|(_, rows)| rows)
            .map(|(key, _)| key)
            .filter(|key| key.starts_with(&prefix))
            .collect();
        assert_eq!(found, expected);
        let view = db.snapshot_read().unwrap();
        let values: BTreeSet<i64> = self.0.iter().map(|&(value, _)| value).collect();
        let (id, generation) = (index.id.get(), index.generation.get());
        assert_eq!(
            (
                view.index_entry_count(id, generation).unwrap(),
                view.index_distinct_count(id, generation).unwrap(),
            ),
            (self.0.len() as u64, values.len() as u64)
        );
    }
}

#[derive(Clone, Copy)]
struct Index {
    id: IndexId,
    generation: Generation,
    job: IndexJobId,
}

impl Index {
    fn create(db: &Database, label: LabelId) -> Index {
        let job = db.create_index(label, PROP).unwrap();
        let (id, generation) = db
            .snapshot_read()
            .unwrap()
            .index_definition(label.get(), PROP.get())
            .unwrap()
            .unwrap();
        Index {
            id,
            generation,
            job,
        }
    }

    /// Completes the build of an index that has nothing to scan.
    fn finish_empty_build(self, db: &Database) {
        assert_eq!(
            db.run_index_job_segment(self.job, 1).unwrap(),
            SegmentOutcome::Completed
        );
        self.assert_state(db, JobStatus::Online, IndexState::Online);
    }

    /// The build job and the index's catalog row, which are written separately.
    fn assert_state(self, db: &Database, job: JobStatus, index: IndexState) {
        let view = db.snapshot_read().unwrap();
        let found = view.index_job(self.job.get()).unwrap().unwrap().status;
        assert_eq!(found, job);
        let row = view
            .index_catalog(self.id.get(), self.generation.get())
            .unwrap()
            .unwrap();
        assert_eq!(row.state, index);
    }

    fn key(self, value: i64, node: u64) -> Vec<u8> {
        let order = order_key::encode(&Value::Int(value)).unwrap();
        tables::k_prop_index(self.id.get(), self.generation.get(), &order, node)
    }

    /// Reads the index's whole key range through its cursor.
    fn read(self, db: &Database) -> usize {
        let (low, high) = (self.key(i64::MIN, 0), self.key(i64::MAX, u64::MAX));
        db.snapshot_read()
            .unwrap()
            .prop_index_cursor(
                Bound::Included(low.as_slice()),
                Bound::Included(high.as_slice()),
                None,
            )
            .unwrap()
            .map(Result::unwrap)
            .count()
    }
}

/// The removed entries the engine skipped and its `UserKeyComparisonCount` while `run` ran on this
/// thread.
fn counted(run: impl FnOnce()) -> (u64, u64) {
    set_perf_stats(PerfStatsLevel::EnableCount);
    let mut context = PerfContext::default();
    context.reset();
    run();
    let removed = context.metric(PerfMetric::InternalDeleteSkippedCount);
    let comparisons = context.metric(PerfMetric::UserKeyComparisonCount);
    set_perf_stats(PerfStatsLevel::Disable);
    (removed, comparisons)
}

/// The removed entries and the internal keys the engine skipped while `run` ran on this thread.
fn skipped<T>(run: impl FnOnce() -> T) -> (T, u64, u64) {
    set_perf_stats(PerfStatsLevel::EnableCount);
    let mut context = PerfContext::default();
    context.reset();
    let out = run();
    let removed = context.metric(PerfMetric::InternalDeleteSkippedCount);
    let keys = context.metric(PerfMetric::InternalKeySkippedCount);
    set_perf_stats(PerfStatsLevel::Disable);
    (out, removed, keys)
}

/// A second instance of the store's engine, which the engine supports beside the writer. It sees
/// what the writer had committed when it was opened.
fn secondary(store: &Store) -> rocksdb::DB {
    let mut options = rocksdb::Options::default();
    options.set_max_open_files(-1);
    let families = rocksdb::DB::list_cf(&options, &store.path).unwrap();
    let own = store.path.with_file_name("secondary");
    rocksdb::DB::open_cf_as_secondary(&options, &store.path, &own, families).unwrap()
}

/// The removals the engine holds for the index, in table files and unflushed.
fn removals_held(store: &Store) -> (u64, u64) {
    let engine = secondary(store);
    let in_tables = engine
        .live_files()
        .unwrap()
        .iter()
        .filter(|file| file.column_family_name == "prop_index")
        .map(|file| file.num_deletions)
        .sum();
    let family = engine.cf_handle("prop_index").unwrap();
    let unflushed = [
        "rocksdb.num-deletes-active-mem-table",
        "rocksdb.num-deletes-imm-mem-tables",
    ]
    .into_iter()
    .map(|name| {
        engine
            .property_int_value_cf(&family, name)
            .unwrap()
            .unwrap()
    })
    .sum();
    (in_tables, unflushed)
}

/// One printed row. `per` is the number of entries the counted operation works on.
struct Row {
    case: String,
    held: Held,
    removed: i64,
    per: u64,
}

/// Counts one operation, shows that the removed entries are still there before and after it, and
/// prints the row. `range` holds them: reading it must skip each, which also shows that the counter
/// sees them.
fn count<T>(row: Row, store: &Store, range: Index, operation: impl FnOnce(&Database) -> T) -> T {
    let Row {
        case,
        held,
        removed,
        per,
    } = row;
    let removed = removed as u64;
    let before = removals_held(store);
    match held {
        Held::Tables => assert_eq!(before, (removed, 0)),
        Held::Memtable => assert_eq!(before, (0, removed)),
    }
    let (_, seen, _) = skipped(|| range.read(store.db()));
    assert!(seen >= removed, "the counter saw {seen} of {removed}");
    let (out, deletes, keys) = skipped(|| operation(store.db()));
    println!(
        "{case:<52} {held:<8?} bounded  removed={removed:<5} \
         removed_skipped={deletes}/{per} internal_keys_skipped={keys}/{per}"
    );
    assert!(deletes <= FLAT * per, "{deletes} for {per} entries");
    // The operation itself removes at most one entry.
    let after = removals_held(store);
    assert_eq!(after.0, before.0);
    assert!((before.1..=before.1 + 1).contains(&after.1), "{after:?}");
    out
}

fn props(value: i64) -> PropMap {
    PropMap::from([(PROP, Value::Int(value))])
}

/// Creates one node per value in one commit.
fn create_nodes(
    db: &Database,
    label: LabelId,
    values: impl Iterator<Item = i64>,
) -> Vec<(i64, u64)> {
    let write = db.begin_write().unwrap();
    let entries = values
        .map(|value| {
            let node = write.create_node(vec![label], props(value)).unwrap();
            (value, node.get())
        })
        .collect();
    write.commit().unwrap();
    entries
}

/// Deletes the nodes in one commit. Where values are shared they go highest first, which keeps the
/// setup's own walks short and leaves the same removed entries.
fn delete_nodes(db: &Database, data: Data, entries: &[(i64, u64)]) {
    let mut entries = entries.to_vec();
    if !matches!(data, Data::AllDifferent) {
        entries.reverse();
    }
    let write = db.begin_write().unwrap();
    for (_, node) in entries {
        write.delete_node(NodeId(node)).unwrap();
    }
    write.commit().unwrap();
}

/// An online index whose first `removed` entries, by node, were deleted, with the survivors
/// after them.
fn removed_in_front(
    store: Store,
    held: Held,
    data: Data,
    removed: i64,
) -> (Store, Index, Model, Vec<(i64, u64)>) {
    let db = store.db();
    let index = Index::create(db, LABEL);
    index.finish_empty_build(db);
    let entries = create_nodes(
        db,
        LABEL,
        (0..removed + SURVIVORS).map(|position| data.value(position)),
    );
    db.flush_for_test().unwrap();
    let (gone, survivors) = entries.split_at(removed as usize);
    delete_nodes(db, data, gone);
    held.settle(db);
    let model = Model(survivors.iter().copied().collect());
    model.check(db, index);
    (store, index, model, survivors.to_vec())
}

#[test]
fn delete_after_removals() {
    for (held, data) in cases() {
        for removed in SIZES {
            let (store, index, mut model, survivors) =
                removed_in_front(Store::new(), held, data, removed);
            let (value, node) = survivors[0];
            let row = Row {
                case: format!("delete {data:?}"),
                held,
                removed,
                per: 1,
            };
            count(row, &store, index, |db| {
                db.delete_node(NodeId(node)).unwrap()
            });
            model.0.remove(&(value, node));
            model.check(store.db(), index);
        }
    }
}

#[test]
fn update_after_removals() {
    for (held, data) in cases() {
        for removed in SIZES {
            let (store, index, mut model, survivors) =
                removed_in_front(Store::new(), held, data, removed);
            let (value, node) = survivors[0];
            let row = Row {
                case: format!("update {data:?}"),
                held,
                removed,
                per: 1,
            };
            count(row, &store, index, |db| {
                db.set_node_prop(NodeId(node), PROP, Value::Int(TOP))
                    .unwrap()
            });
            model.0.remove(&(value, node));
            model.0.insert((TOP, node));
            model.check(store.db(), index);
        }
    }
}

#[test]
fn insert_after_removals() {
    let inserts = [
        ("AllDifferent, new highest", Data::AllDifferent, TOP),
        ("AllDifferent, lowest removed again", Data::AllDifferent, 0),
        ("Hundred, a shared value", Data::Hundred, 0),
        ("One, the shared value", Data::One, 0),
    ];
    for held in Held::ALL {
        for (name, data, value) in inserts {
            for removed in SIZES {
                let (store, index, mut model, _) =
                    removed_in_front(Store::new(), held, data, removed);
                let row = Row {
                    case: format!("insert {name}"),
                    held,
                    removed,
                    per: 1,
                };
                let node = count(row, &store, index, |db| {
                    db.create_node(vec![LABEL], props(value)).unwrap()
                });
                model.0.insert((value, node.get()));
                model.check(store.db(), index);
            }
        }
    }
}

/// The first nodes are built, then deleted while the build is still running; the counted step
/// builds the rest.
#[test]
fn build_after_removals() {
    for (held, data) in cases() {
        for removed in SIZES {
            let store = Store::new();
            let db = store.db();
            let entries = create_nodes(
                db,
                LABEL,
                (0..removed + SURVIVORS).map(|position| data.value(position)),
            );
            let index = Index::create(db, LABEL);
            assert_eq!(
                db.run_index_job_segment(index.job, removed as u64).unwrap(),
                SegmentOutcome::Progressed
            );
            db.flush_for_test().unwrap();
            let (gone, survivors) = entries.split_at(removed as usize);
            delete_nodes(db, data, gone);
            held.settle(db);
            // No survivor is indexed yet.
            Model::default().check(db, index);
            index.assert_state(db, JobStatus::Building, IndexState::Building);

            let per = SURVIVORS as u64;
            let row = Row {
                case: format!("build, per entry, {data:?}"),
                held,
                removed,
                per,
            };
            let outcome = count(row, &store, index, |db| {
                db.run_index_job_segment(index.job, 2 * per).unwrap()
            });
            assert_eq!(outcome, SegmentOutcome::Completed);
            index.assert_state(db, JobStatus::Online, IndexState::Online);
            Model(survivors.iter().copied().collect()).check(db, index);
        }
    }
}

/// The index's keys from `low` to `high`, both included, read by the engine alone and at most
/// `take` of them, with the removed entries it skipped. `bounded` gives the iterator an upper
/// bound just past `high`, as the database's own reads do.
fn engine_read(
    engine: &rocksdb::DB,
    low: &[u8],
    high: &[u8],
    take: usize,
    bounded: bool,
) -> (Vec<Vec<u8>>, u64) {
    let family = engine.cf_handle("prop_index").unwrap();
    let mut options = rocksdb::ReadOptions::default();
    if bounded {
        options.set_iterate_upper_bound([high, &[0]].concat());
    }
    let (keys, removed, _) = skipped(|| {
        let mut iterator = engine.raw_iterator_cf_opt(&family, options);
        let mut keys = Vec::new();
        iterator.seek(low);
        while let Some(key) = iterator.key().filter(|key| *key <= high) {
            keys.push(key.to_vec());
            if keys.len() == take {
                break;
            }
            iterator.next();
        }
        iterator.status().unwrap();
        keys
    });
    (keys, removed)
}

/// What a read row is held to. The growing counts are only printed.
#[derive(Clone, Copy, PartialEq)]
enum ReadCheck {
    Reported,
    /// A first entry that lies before every removed entry: the database's cursor skips none, and
    /// the engine alone stays flat with or without a bound. A read that stops at its first entry
    /// never reaches them, so these rows pass without a bound too.
    FirstEntry,
    /// The removed entries all lie past the range: neither the database's cursor nor a bounded
    /// engine iterator skips any.
    PastBound,
}

/// Counts one read of the values `low..=high`, stopping after `take` entries, through the
/// database's cursor and through the engine alone with and without an upper bound. All three must
/// return the model's entries. The counts are printed and held to `check`.
fn count_read(
    case: &str,
    removed: i64,
    store: &Store,
    index: Index,
    model: &Model,
    (low, high, take): (i64, i64, usize),
    check: ReadCheck,
) {
    let (from, to) = (index.key(low, 0), index.key(high, u64::MAX));
    let expected: Vec<(i64, u64)> = model
        .0
        .iter()
        .copied()
        .filter(|&(value, _)| (low..=high).contains(&value))
        .take(take)
        .collect();
    let nodes: Vec<u64> = expected.iter().map(|&(_, node)| node).collect();
    let keys: Vec<Vec<u8>> = expected
        .iter()
        .map(|&(value, node)| index.key(value, node))
        .collect();

    let view = store.db().snapshot_read().unwrap();
    let (found, database, _) = skipped(|| {
        view.prop_index_cursor(
            Bound::Included(from.as_slice()),
            Bound::Included(to.as_slice()),
            None,
        )
        .unwrap()
        .take(take)
        .map(Result::unwrap)
        .collect::<Vec<u64>>()
    });
    assert_eq!(found, nodes);
    let engine = secondary(store);
    let (found, unbounded) = engine_read(&engine, &from, &to, take, false);
    assert_eq!(found, keys);
    let (found, bounded) = engine_read(&engine, &from, &to, take, true);
    assert_eq!(found, keys);
    let label = if check == ReadCheck::Reported {
        "reported"
    } else {
        "bounded"
    };
    println!(
        "{case:<52} {label:<8} removed={removed:<5} rows={:<4} removed_skipped={database} \
         engine_no_bound={unbounded} engine_upper_bound={bounded}",
        nodes.len()
    );
    match check {
        ReadCheck::Reported => {}
        ReadCheck::FirstEntry => {
            assert_eq!(database, 0);
            let counts = [unbounded, bounded];
            assert!(counts.iter().all(|&count| count <= FLAT), "{counts:?}");
        }
        ReadCheck::PastBound => assert_eq!((database, bounded), (0, 0)),
    }
}

/// Equality, range and first-entry reads with the removed entries before the live ones.
#[test]
fn reads_with_removed_entries_in_front() {
    for data in Data::ALL {
        for removed in SIZES {
            let (store, index, model, survivors) =
                removed_in_front(Store::new(), Held::Tables, data, removed);
            assert_eq!(removals_held(&store), (removed as u64, 0));
            let read = |name: &str, range: (i64, i64), take: usize| {
                let case = format!("front {data:?}, {name}");
                let check = ReadCheck::Reported;
                count_read(
                    &case,
                    removed,
                    &store,
                    index,
                    &model,
                    (range.0, range.1, take),
                    check,
                );
            };
            let live = survivors[0].0;
            let top = survivors.iter().map(|&(value, _)| value).max().unwrap();
            read("equality, a live value", (live, live), usize::MAX);
            if matches!(data, Data::AllDifferent) {
                read("equality, a removed value", (0, 0), usize::MAX);
            }
            read("range, all values", (0, top), usize::MAX);
            read("first entry of all values", (0, top), 1);
        }
    }
}

/// The same reads with the removed entries after the live ones, so that a range ends where they
/// begin.
#[test]
fn reads_with_removed_entries_behind() {
    for data in Data::ALL {
        for removed in SIZES {
            let store = Store::new();
            let db = store.db();
            let index = Index::create(db, LABEL);
            index.finish_empty_build(db);
            let entries = create_nodes(
                db,
                LABEL,
                (0..SURVIVORS + removed).map(|position| data.value(position)),
            );
            db.flush_for_test().unwrap();
            let (live, gone) = entries.split_at(SURVIVORS as usize);
            delete_nodes(db, data, gone);
            db.flush_for_test().unwrap();
            let model = Model(live.iter().copied().collect());
            model.check(db, index);
            assert_eq!(removals_held(&store), (removed as u64, 0));
            let read = |name: &str, range: (i64, i64), take: usize, check: ReadCheck| {
                let case = format!("behind {data:?}, {name}");
                count_read(
                    &case,
                    removed,
                    &store,
                    index,
                    &model,
                    (range.0, range.1, take),
                    check,
                );
            };
            let top = live.iter().map(|&(value, _)| value).max().unwrap();
            // Where values are shared, the removed entries have the live values too, so they lie
            // inside these ranges and not past them. With all values different, the highest-value
            // and whole-range rows fail without the database's bound; the lowest-value row does
            // not, its next live entry coming before the removed ones.
            let check = if matches!(data, Data::AllDifferent) {
                ReadCheck::PastBound
            } else {
                ReadCheck::Reported
            };
            read("equality, the lowest value", (0, 0), usize::MAX, check);
            read(
                "equality, the highest live value",
                (top, top),
                usize::MAX,
                check,
            );
            read("range, all live values", (0, top), usize::MAX, check);
            read(
                "first entry of all live values",
                (0, top),
                1,
                ReadCheck::FirstEntry,
            );
        }
    }
}

/// Reads of the highest value when a later, dropped index's removed entries follow it.
#[test]
fn reads_before_a_dropped_index() {
    for removed in SIZES {
        let store = Store::new();
        let db = store.db();
        let index = Index::create(db, LABEL);
        index.finish_empty_build(db);
        let later = Index::create(db, LATER_LABEL);
        later.finish_empty_build(db);
        let model = Model(create_nodes(db, LABEL, 1..3).into_iter().collect());
        create_nodes(db, LATER_LABEL, 0..removed);
        db.flush_for_test().unwrap();
        let job = db.drop_index(LATER_LABEL, PROP).unwrap();
        let batch = 500;
        let completed = (0..2 * removed as u64 / batch + 2)
            .any(|_| db.run_index_job_segment(job, batch).unwrap() == SegmentOutcome::Completed);
        assert!(completed, "the drop job did not finish");
        db.flush_for_test().unwrap();
        assert_eq!(removals_held(&store), (removed as u64, 0));
        assert!(index.key(i64::MAX, u64::MAX) < later.key(i64::MIN, 0));
        let read = |name: &str, range: (i64, i64), take: usize, check: ReadCheck| {
            let case = format!("dropped index behind, {name}");
            count_read(
                &case,
                removed,
                &store,
                index,
                &model,
                (range.0, range.1, take),
                check,
            );
        };
        read(
            "equality, the highest value",
            (2, 2),
            usize::MAX,
            ReadCheck::PastBound,
        );
        read(
            "range to the highest value",
            (1, 2),
            usize::MAX,
            ReadCheck::PastBound,
        );
        read(
            "first entry of that range",
            (1, 2),
            1,
            ReadCheck::FirstEntry,
        );
    }
}

/// What one large transaction does to each of many indexed nodes.
#[derive(Clone, Copy, Debug)]
enum Change {
    Delete,
    Update,
}

impl Change {
    fn apply(self, write: &WriteTxn<'_>, data: Data, position: i64, node: u64) {
        match self {
            Change::Delete => {
                write.delete_node(NodeId(node)).unwrap();
            }
            // As many different new values as old ones, all above them.
            Change::Update => write
                .set_node_prop(NodeId(node), PROP, Value::Int(TOP + data.value(position)))
                .unwrap(),
        }
    }
}

/// One transaction deletes many nodes, or changes their indexed property. Its removals are pending,
/// not in the engine's tables or memtable, so the engine's removed-entry count does not see them.
/// `UserKeyComparisonCount` records the comparisons the engine instruments; the pending batch also
/// calls its comparator directly. The comparisons for each entry must not grow with the number of
/// entries, and a shared value may cost at most twice what different values do.
#[test]
fn changes_in_one_transaction() {
    for change in [Change::Delete, Change::Update] {
        let [different, hundred, one] = Data::ALL.map(|data| {
            [SIZES[0], SIZES[2]].map(|removed| in_one_transaction(change, data, removed))
        });
        assert!(
            different[1] <= 1.25 * different[0],
            "{change:?}: {different:?}"
        );
        for shared in [hundred, one] {
            assert!(shared[1] <= 1.25 * shared[0], "{change:?}: {shared:?}");
            assert!(
                shared[1] <= 2.0 * different[1],
                "{change:?}: {shared:?} beside {different:?}"
            );
        }
    }
}

/// Changes `removed` nodes in one transaction and returns the comparisons for each. A read and a
/// deletion after them are printed.
fn in_one_transaction(change: Change, data: Data, removed: i64) -> f64 {
    let store = Store::new();
    let db = store.db();
    let index = Index::create(db, LABEL);
    index.finish_empty_build(db);
    let entries = create_nodes(
        db,
        LABEL,
        (0..removed + SURVIVORS).map(|position| data.value(position)),
    );
    db.flush_for_test().unwrap();
    let (gone, survivors) = entries.split_at(removed as usize);
    let (value, node) = survivors[0];

    let write = db.begin_write().unwrap();
    let all = counted(|| {
        for (position, &(_, node)) in (0..).zip(gone) {
            change.apply(&write, data, position, node);
        }
    });
    let read = counted(|| {
        let (from, to) = (index.key(value, 0), index.key(value, u64::MAX));
        let view = write.local_read();
        let found = view
            .prop_index_cursor(
                Bound::Included(from.as_slice()),
                Bound::Included(to.as_slice()),
                None,
            )
            .unwrap()
            .map(Result::unwrap)
            .next();
        assert_eq!(found, Some(node));
    });
    let one = counted(|| write.delete_node(NodeId(node)).unwrap());
    // Nothing is committed, so the engine holds no removal yet.
    assert_eq!(removals_held(&store), (0, 0));
    write.commit().unwrap();

    let mut model = Model(survivors[1..].iter().copied().collect());
    if matches!(change, Change::Update) {
        for (position, &(_, node)) in (0..).zip(gone) {
            model.0.insert((TOP + data.value(position), node));
        }
    }
    model.check(db, index);

    for (name, (deletes, comparisons), per) in [
        ("all of them", all, removed as u64),
        ("equality read after them", read, 1),
        ("one more delete", one, 1),
    ] {
        println!(
            "{:<52} removed={removed:<5} removed_skipped={deletes}/{per} \
             UserKeyComparisonCount={comparisons}/{per}",
            format!("pending {change:?} {data:?}, {name}")
        );
    }
    all.1 as f64 / removed as f64
}

/// A maintenance compaction that rewrites the removals with the entries under them clears them,
/// flushed or not, and reads step over none.
#[test]
fn maintenance_clears_removed_entries() {
    for held in Held::ALL {
        let (store, index, model, _) =
            removed_in_front(Store::new(), held, Data::Hundred, SIZES[0]);
        let (_, before, _) = skipped(|| index.read(store.db()));
        assert!(before >= SIZES[0] as u64, "{before}");

        store.db().maintain().unwrap();

        assert_eq!(removals_held(&store), (0, 0), "{held:?}");
        let (found, after, _) = skipped(|| index.read(store.db()));
        assert_eq!((found, after), (SURVIVORS as usize, 0), "{held:?}");
        model.check(store.db(), index);
    }
}

/// Removals with no older table under them: the compaction moves their file to the bottom level
/// without rewriting it, and the engine rewrites it once a later read has finished.
#[test]
fn removals_maintenance_only_moves_are_cleared_after_a_read() {
    let store = Store::open(|path| Database::create(path));
    let db = store.db();
    let index = Index::create(db, LABEL);
    index.finish_empty_build(db);
    let entries = create_nodes(db, LABEL, 0..SIZES[0] + SURVIVORS);
    delete_nodes(db, Data::AllDifferent, &entries[..SIZES[0] as usize]);
    db.flush_for_test().unwrap();

    db.maintain().unwrap();
    db.settle_background_work_for_test().unwrap();
    let (_, first, _) = skipped(|| index.read(db));
    db.settle_background_work_for_test().unwrap();
    let (_, second, _) = skipped(|| index.read(db));

    assert_eq!((first, second), (SIZES[0] as u64, 0));
}

/// An index created later is filled, dropped and cleaned up: its removed entries follow the
/// earlier index's highest value.
#[test]
fn highest_value_before_a_dropped_index() {
    for held in Held::ALL {
        for removed in SIZES {
            let store = Store::new();
            let db = store.db();
            let index = Index::create(db, LABEL);
            index.finish_empty_build(db);
            let later = Index::create(db, LATER_LABEL);
            later.finish_empty_build(db);
            let mut model = Model(create_nodes(db, LABEL, 1..3).into_iter().collect());
            create_nodes(db, LATER_LABEL, 0..removed);
            db.flush_for_test().unwrap();
            let job = db.drop_index(LATER_LABEL, PROP).unwrap();
            let batch = 500;
            let completed = (0..2 * removed as u64 / batch + 2).any(|_| {
                db.run_index_job_segment(job, batch).unwrap() == SegmentOutcome::Completed
            });
            assert!(completed, "the drop job did not finish");
            held.settle(db);
            assert!(index.key(i64::MAX, u64::MAX) < later.key(i64::MIN, 0));
            model.check(db, index);

            let row = |operation: &str| Row {
                case: format!("{operation} highest, dropped index behind"),
                held,
                removed,
                per: 1,
            };
            let node = count(row("insert"), &store, later, |db| {
                db.create_node(vec![LABEL], props(TOP)).unwrap()
            });
            model.0.insert((TOP, node.get()));
            model.check(db, index);
            count(row("delete"), &store, later, |db| {
                db.delete_node(node).unwrap()
            });
            model.0.remove(&(TOP, node.get()));
            model.check(db, index);
        }
    }
}

/// With the engine's own compaction on, as a database runs: deletes of a shared value, each
/// followed by a flush. When the engine compacts is its own choice, so nothing about that is
/// asserted: each delete prints what was held, and each size whether a reduction was seen.
#[test]
fn delete_with_automatic_compaction() {
    for data in [Data::Hundred, Data::One] {
        for removed in SIZES {
            let (store, index, mut model, survivors) = removed_in_front(
                Store::open(|path| Database::create(path)),
                Held::Tables,
                data,
                removed,
            );
            let db = store.db();
            let mut most_held = removed as u64;
            let mut reduced = false;
            for (round, &(value, node)) in (1..).zip(survivors.iter().take(3)) {
                db.settle_background_work_for_test().unwrap();
                let levels: Vec<i32> = db
                    .live_table_files_for_test()
                    .unwrap()
                    .iter()
                    .filter(|file| file.family == "prop_index")
                    .map(|file| file.level)
                    .collect();
                let held = removals_held(&store);
                let (_, seen, _) = skipped(|| index.read(db));
                assert!(
                    seen >= held.0 + held.1,
                    "the counter saw {seen} of {held:?}"
                );
                reduced |= held.0 + held.1 < most_held;
                most_held = most_held.max(held.0 + held.1);
                let (_, deletes, _) = skipped(|| db.delete_node(NodeId(node)).unwrap());
                println!(
                    "compaction on, delete {data:?} removed={removed:<5} delete#{round} \
                     file_levels={levels:?} held={held:?} range_skipped={seen} \
                     removed_skipped={deletes}"
                );
                model.0.remove(&(value, node));
                model.check(db, index);
                db.flush_for_test().unwrap();
            }
            println!(
                "compaction on, delete {data:?} removed={removed:<5} reduction_seen={reduced}"
            );
        }
    }
}

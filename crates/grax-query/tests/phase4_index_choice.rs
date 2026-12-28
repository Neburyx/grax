//! Which of two indexes a pattern is sought in.

use std::cell::RefCell;
use std::collections::HashMap;
use std::num::NonZeroUsize;

use grax_core::{MemoryGovernor, PropMap, RowBatch, Value};
use grax_index::{EstimateBasis, Index, IndexKey, Predicate, PropIndex, SelectedIndex};
use grax_query::{
    bind_statement, execute_chunked_into_sink, execute_ddl, lower_physical, lower_statement,
    parse_statement, prepare_statement, prepare_statement_with_values, push_down_filters,
    select_seed_and_order, BoundStatement, Caps, ChunkSink, PhysicalParsedStatement,
};
use grax_storage::{
    Database, QueryReadProduct, RefCatalog, SegmentOutcome, SnapshotRead, StoreGraphStats, WriteTxn,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::NoProfile;

/// Of 1000 titles, 900 are movies, and `votes` is each title's own.
const COMMON: i64 = 900;

#[derive(Default)]
struct Rows(Vec<String>);

impl ChunkSink for Rows {
    fn columns(&mut self, _: Vec<String>) {}

    fn batch(&mut self, batch: RowBatch) {
        self.0
            .extend(batch.rows().iter().map(|row| format!("{row:?}")));
    }
}

/// `name` is as unique as `votes`, and sorts with it.
fn title(write: &WriteTxn<'_>, votes: i64, kind: &str) {
    let label = write.intern_label("Title").unwrap();
    let props = PropMap::from([
        (write.intern_propkey("votes").unwrap(), Value::Int(votes)),
        (
            write.intern_propkey("kind").unwrap(),
            Value::Str(kind.into()),
        ),
        (
            write.intern_propkey("name").unwrap(),
            Value::Str(format!("n{votes:04}")),
        ),
    ]);
    write.create_node(vec![label], props).unwrap();
}

fn index_on(db: &Database, label: &str, prop: &str) {
    let src = format!("CREATE INDEX ON :{label}({prop})");
    let view = db.snapshot_read().unwrap();
    let prepared = prepare_statement(&parse_statement(&src).unwrap(), &view).unwrap();
    drop(view);
    let job = execute_ddl(&prepared.physical, db).unwrap().job_id;
    while db.run_index_job_segment(job, 4096).unwrap() == SegmentOutcome::Progressed {}
}

/// A database of titles with an index on `kind`, `votes` and `name`.
fn with_titles(name: &str, check: impl FnOnce(&Database)) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    for i in 0..1000 {
        title(&write, i, if i < COMMON { "movie" } else { "short" });
    }
    write.commit().unwrap();
    // No node has `rare`.
    for index in ["kind", "votes", "name", "rare"] {
        index_on(db, "Title", index);
    }
    check(db);
    owned.close().unwrap();
}

/// The property whose index the plan of `src` seeks in.
fn sought<R: QueryReadProduct>(view: &R, src: &str, values: &HashMap<String, Value>) -> String {
    let parsed = parse_statement(src).unwrap();
    let prepared = prepare_statement_with_values(&parsed, view, values).unwrap();
    let plan = format!("{:?}", prepared.physical);
    for value in values.values() {
        if let Value::Str(value) = value {
            assert!(!plan.contains(value.as_str()), "{plan}");
        }
    }
    sought_in(view, &plan)
}

fn sought_in<R: QueryReadProduct>(view: &R, plan: &str) -> String {
    let seek = &plan[plan.find("IndexSeekScan").expect("an index seek")..];
    let id = &seek[seek.find("PropKeyId(").unwrap() + "PropKeyId(".len()..];
    let id = grax_core::PropKeyId(id[..id.find(')').unwrap()].parse().unwrap());
    grax_storage::Catalog::propkey_name(&RefCatalog::new(view), id)
        .unwrap()
        .unwrap()
}

fn answer(db: &Database, src: &str, values: &HashMap<String, Value>) -> Vec<String> {
    answer_within(db, 1 << 24, src, values)
}

fn answer_within(
    db: &Database,
    bytes: usize,
    src: &str,
    values: &HashMap<String, Value>,
) -> Vec<String> {
    let view = db.snapshot_read().unwrap();
    let prepared =
        prepare_statement_with_values(&parse_statement(src).unwrap(), &view, values).unwrap();
    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let governor = MemoryGovernor::new(bytes);
    let mut rows = Rows::default();
    execute_chunked_into_sink(
        &prepared.physical,
        &prepared.scopes,
        &topology,
        &RefCatalog::new(&view),
        values,
        db.database_id(),
        &governor,
        Caps::default(),
        None,
        NonZeroUsize::MIN,
        &NoProfile,
        &mut rows,
    )
    .unwrap();
    rows.0.sort();
    rows.0
}

fn query(filter: &str) -> String {
    format!("MATCH (t:Title) WHERE {filter} RETURN t.votes")
}

#[test]
fn the_index_with_fewer_hits_is_sought_in() {
    with_titles("index-choice-literals", |db| {
        let view = db.snapshot_read().unwrap();
        let none = HashMap::new();
        for (filter, index, rows) in [
            ("t.kind = 'movie' AND t.votes >= 890", "votes", 10),
            ("t.votes >= 890 AND t.kind = 'movie'", "votes", 10),
            ("t.kind = 'short' AND t.votes >= 100", "kind", 100),
            ("t.kind = 'short' AND t.votes = 950", "votes", 1),
            (
                "t.kind = 'movie' AND t.votes > 5 AND t.votes < 8",
                "votes",
                2,
            ),
        ] {
            assert_eq!(sought(&view, &query(filter), &none), index, "{filter}");
            assert_eq!(answer(db, &query(filter), &none).len(), rows, "{filter}");
        }
    });
}

#[test]
fn parameter_values_choose_and_without_them_the_averages_do() {
    with_titles("index-choice-values", |db| {
        let view = db.snapshot_read().unwrap();
        let src = query("t.kind = $kind AND t.votes >= $least");
        let values = HashMap::from([
            ("kind".to_owned(), Value::Str("movie".into())),
            ("least".to_owned(), Value::Int(890)),
        ]);
        assert_eq!(sought(&view, &src, &values), "votes");
        assert_eq!(sought(&view, &src, &HashMap::new()), "kind");
        assert_eq!(answer(db, &src, &values).len(), 10);
    });
}

#[test]
fn a_statement_a_limit_ends_early_counts_no_range() {
    with_titles("index-choice-limit", |db| {
        let view = db.snapshot_read().unwrap();
        let src = format!("{} LIMIT 3", query("t.kind = 'movie' AND t.votes >= 890"));
        assert_eq!(sought(&view, &src, &HashMap::new()), "kind");
        assert_eq!(counted(&view, &src, 100_000).1, Vec::new());
        let sorted = format!(
            "{} ORDER BY t.votes LIMIT 3",
            query("t.kind = 'movie' AND t.votes >= 890")
        );
        assert_eq!(sought(&view, &sorted, &HashMap::new()), "votes");
    });
}

#[test]
fn a_write_transaction_counts_its_own_entries() {
    with_titles("index-choice-write", |db| {
        let src = query("t.kind = 'movie' AND t.votes >= 0 AND t.votes < 1");
        let write = db.begin_write().unwrap();
        let none = HashMap::new();
        assert_eq!(sought(&write.local_read(), &src, &none), "votes");
        for _ in 0..1000 {
            title(&write, 0, "short");
        }
        assert_eq!(sought(&write.local_read(), &src, &none), "kind");
        drop(write);
    });
}

/// A `PropIndex` that notes what each count of a range or prefix came to.
struct Counted<'a> {
    index: PropIndex<'a, SnapshotRead>,
    walks: RefCell<Vec<Option<u64>>>,
}

impl Index for Counted<'_> {
    fn cardinality(&self, key: IndexKey, basis: EstimateBasis<'_>) -> Option<u64> {
        self.index.cardinality(key, basis)
    }

    fn hits(&self, key: IndexKey, predicate: &Predicate, limit: u64) -> Option<u64> {
        let found = self.index.hits(key, predicate, limit);
        if !matches!(predicate, Predicate::Eq(_)) {
            self.walks.borrow_mut().push(found);
        }
        found
    }

    fn selected_index(&self, key: IndexKey) -> Option<SelectedIndex> {
        self.index.selected_index(key)
    }
}

/// The index sought for `src` when `budget` entries may be counted, and what each count came to.
fn counted(view: &SnapshotRead, src: &str, budget: u64) -> (String, Vec<Option<u64>>) {
    let catalog = RefCatalog::new(view);
    let index = Counted {
        index: PropIndex::new(view).with_count_budget(budget),
        walks: RefCell::default(),
    };
    let bound = bind_statement(&parse_statement(src).unwrap(), &catalog).unwrap();
    let BoundStatement::Query(query) = &bound.statement else {
        panic!("a query");
    };
    let scopes: Vec<_> = query.segments.iter().map(|s| s.scope.clone()).collect();
    let carried: Vec<_> = query.segments.iter().map(|s| s.carried.clone()).collect();
    let logical = push_down_filters(lower_statement(&bound), &scopes);
    let stats = StoreGraphStats::new(view);
    let seeded = select_seed_and_order(logical, &carried, &stats, &catalog, &index).unwrap();
    let physical: PhysicalParsedStatement = lower_physical(seeded, &index);
    let sought = sought_in(view, &format!("{physical:?}"));
    (sought, index.walks.into_inner())
}

#[test]
fn a_prefix_is_counted() {
    with_titles("index-choice-prefix", |db| {
        let view = db.snapshot_read().unwrap();
        let src = query("t.kind = 'movie' AND t.name STARTS WITH 'n001'");
        assert_eq!(sought(&view, &src, &HashMap::new()), "name");
        assert_eq!(answer(db, &src, &HashMap::new()).len(), 10);
    });
}

#[test]
fn the_same_statement_with_other_values_takes_another_index() {
    with_titles("index-choice-again", |db| {
        let view = db.snapshot_read().unwrap();
        let src = query("t.kind = $kind AND t.votes >= $least");
        for (kind, least, index, rows) in [("movie", 890, "votes", 10), ("short", 100, "kind", 100)]
        {
            let values = HashMap::from([
                ("kind".to_owned(), Value::Str(kind.into())),
                ("least".to_owned(), Value::Int(least)),
            ]);
            assert_eq!(sought(&view, &src, &values), index);
            assert_eq!(answer(db, &src, &values).len(), rows);
        }
    });
}

#[test]
fn a_bound_too_long_for_the_index_is_not_nothing() {
    with_titles("index-choice-long", |db| {
        let view = db.snapshot_read().unwrap();
        let values = HashMap::from([("end".to_owned(), Value::Str("z".repeat(3000)))]);
        // Execution scans the label for it, so the index with 100 hits is the one.
        let alone = query("t.kind = 'short' AND t.name < $end");
        assert_eq!(sought(&view, &alone, &values), "kind");
        assert_eq!(answer(db, &alone, &values).len(), 100);
        // With the long bound dropped, the other is still counted.
        let other = query("t.kind = 'movie' AND t.name >= 'n0890' AND t.name < $end");
        assert_eq!(sought(&view, &other, &values), "name");
        assert_eq!(answer(db, &other, &values).len(), 10);
    });
}

#[test]
fn a_missing_parameter_keeps_its_error() {
    with_titles("index-choice-missing", |db| {
        let view = db.snapshot_read().unwrap();
        let src = query("t.kind = 'movie' AND t.votes >= $least");
        let parsed = parse_statement(&src).unwrap();
        let none = HashMap::new();
        let error = |prepared: grax_query::PreparedStatement| {
            let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
            let governor = MemoryGovernor::new(1 << 24);
            execute_chunked_into_sink(
                &prepared.physical,
                &prepared.scopes,
                &topology,
                &RefCatalog::new(&view),
                &none,
                db.database_id(),
                &governor,
                Caps::default(),
                None,
                NonZeroUsize::MIN,
                &NoProfile,
                &mut Rows::default(),
            )
            .unwrap_err()
            .to_string()
        };
        let with = error(prepare_statement_with_values(&parsed, &view, &none).unwrap());
        assert_eq!(with, error(prepare_statement(&parsed, &view).unwrap()));
        assert!(with.contains("least"), "{with}");
    });
}

#[test]
fn one_budget_bounds_every_count_of_a_statement() {
    with_titles("index-choice-budget", |db| {
        let view = db.snapshot_read().unwrap();
        let src = query("t.votes >= 5 AND t.name >= 'n0999'");
        let (index, walks) = counted(&view, &src, 100_000);
        assert_eq!((index.as_str(), walks), ("name", vec![Some(995), Some(1)]));
        // The first range uses the budget up: the second, of one entry, is not counted.
        let (index, walks) = counted(&view, &src, 50);
        assert_eq!((index.as_str(), walks), ("votes", vec![None, None]));
    });
}

#[test]
fn an_index_that_few_nodes_are_in_does_not_make_a_scan_free() {
    with_titles("index-choice-sparse", |db| {
        let view = db.snapshot_read().unwrap();
        let values = HashMap::from([("end".to_owned(), Value::Str("z".repeat(3000)))]);
        let src = query("t.kind = 'short' AND t.rare < $end");
        assert_eq!(sought(&view, &src, &values), "kind");
    });
}

#[test]
fn a_property_indexed_under_two_labels_is_sought_under_the_smaller() {
    with_titles("index-choice-labels", |db| {
        let write = db.begin_write().unwrap();
        let labels = vec![
            write.intern_label("Title").unwrap(),
            write.intern_label("Extra").unwrap(),
        ];
        let kind = write.intern_propkey("kind").unwrap();
        for _ in 0..5 {
            let props = PropMap::from([(kind, Value::Str("movie".into()))]);
            write.create_node(labels.clone(), props).unwrap();
        }
        write.commit().unwrap();
        index_on(db, "Extra", "kind");
        let view = db.snapshot_read().unwrap();
        let src = "MATCH (t:Title:Extra) WHERE t.kind = $kind RETURN t.votes";
        let values = HashMap::from([("kind".to_owned(), Value::Str("movie".into()))]);
        let parsed = parse_statement(src).unwrap();
        let prepared = prepare_statement_with_values(&parsed, &view, &values).unwrap();
        let plan = format!("{:?}", prepared.physical);
        let extra = grax_storage::Catalog::label_id(&RefCatalog::new(&view), "Extra")
            .unwrap()
            .unwrap();
        let seek = &plan[plan.find("IndexSeekScan").expect("an index seek")..];
        let under = format!("IndexKey {{ label: LabelId({}),", extra.0);
        assert!(seek.contains(&under), "{plan}");
        assert_eq!(answer(db, src, &values).len(), 5);
    });
}

#[test]
fn a_list_competes_by_the_stored_counts_of_its_values() {
    with_titles("index-choice-list", |db| {
        let view = db.snapshot_read().unwrap();
        let src = query("t.kind = 'short' AND t.votes IN $votes");
        let votes = |from: i64, to: i64| {
            HashMap::from([(
                "votes".to_owned(),
                Value::List((from..to).map(Value::Int).collect()),
            )])
        };
        assert_eq!(sought(&view, &src, &votes(900, 950)), "votes");
        assert_eq!(answer(db, &src, &votes(900, 950)).len(), 50);
        assert_eq!(sought(&view, &src, &votes(0, 500)), "kind");
        // The first thousand in order are in no title; values spread over the list are.
        assert_eq!(sought(&view, &src, &votes(-1000, 1000)), "kind");
        // Without the values, a hundred of them at the average are fewer than the average kind.
        assert_eq!(sought(&view, &src, &HashMap::new()), "votes");
    });
}

fn plan_of<R: QueryReadProduct>(view: &R, src: &str, values: &HashMap<String, Value>) -> String {
    let parsed = parse_statement(src).unwrap();
    let prepared = prepare_statement_with_values(&parsed, view, values).unwrap();
    format!("{:?}", prepared.physical)
}

fn ints(items: impl IntoIterator<Item = i64>) -> Value {
    Value::List(items.into_iter().map(Value::Int).collect())
}

fn given<const N: usize>(values: [(&str, Value); N]) -> HashMap<String, Value> {
    HashMap::from(values.map(|(name, value)| (name.to_owned(), value)))
}

#[test]
fn a_list_the_index_cannot_serve_leaves_the_other_filters_sought() {
    with_titles("index-choice-unserved", |db| {
        let view = db.snapshot_read().unwrap();
        let nested = Value::List(vec![ints([0]), Value::Int(995)]);
        for list in [nested, ints(0..100_001)] {
            let values = given([("votes", list)]);
            let ranged = query("t.votes >= 990 AND t.votes IN $votes");
            let plan = plan_of(&view, &ranged, &values);
            assert!(plan.contains("Lower") && !plan.contains("In("), "{ranged}");
            let other = query("t.kind = 'short' AND t.votes IN $votes");
            assert_eq!(sought(&view, &other, &values), "kind");
            let alone = plan_of(&view, &query("t.votes IN $votes"), &values);
            assert!(!alone.contains("IndexSeekScan"));
        }
        // The keys do not fit, so the label is scanned.
        let refused = given([("votes", ints(0..2000))]);
        let src = query("t.votes IN $votes");
        assert_eq!(answer_within(db, 1 << 17, &src, &refused).len(), 1000);
        let longest = given([("votes", ints(0..100_000))]);
        assert!(plan_of(&view, &query("t.votes IN $votes"), &longest).contains("In("));
    });
}

#[test]
fn a_list_and_a_range_leave_the_one_that_reads_less() {
    with_titles("index-choice-list-range", |db| {
        let view = db.snapshot_read().unwrap();
        for limit in ["", " LIMIT 1"] {
            let plan = |filter: &str, votes: Value| {
                let src = query(filter) + limit;
                plan_of(&view, &src, &given([("votes", votes)]))
            };
            let wide = plan("t.votes >= 999 AND t.votes IN $votes", ints(0..1000));
            assert!(wide.contains("Lower") && !wide.contains("In("), "{limit}");
            let narrow = plan("t.votes >= 0 AND t.votes IN $votes", ints([5]));
            assert!(
                narrow.contains("In(") && !narrow.contains("Lower"),
                "{limit}"
            );
        }
    });
}

#[test]
fn of_two_lists_the_shorter_is_priced_and_sought() {
    with_titles("index-choice-two-lists", |db| {
        let view = db.snapshot_read().unwrap();
        let values = given([("a", ints(0..1000)), ("b", ints([950]))]);
        for lists in [
            "t.votes IN $a AND t.votes IN $b",
            "t.votes IN $b AND t.votes IN $a",
        ] {
            let src = query(&format!("{lists} AND t.kind = 'short'"));
            assert_eq!(sought(&view, &src, &values), "votes");
            let plan = plan_of(&view, &src, &values);
            assert!(plan.contains("Parameter(\"b\")))]"), "{plan}");
            assert_eq!(answer(db, &src, &values).len(), 1);
        }
    });
}

#[test]
fn a_value_no_node_has_still_costs_its_seek() {
    with_titles("index-choice-absent", |db| {
        let view = db.snapshot_read().unwrap();
        let src = query("t.name = 'n0001' AND t.votes IN $votes");
        let values = given([("votes", ints(5000..5100))]);
        assert_eq!(sought(&view, &src, &values), "name");
    });
}

#[test]
fn the_values_of_a_sought_list_are_not_in_the_plan() {
    with_titles("index-choice-list-redacted", |db| {
        let view = db.snapshot_read().unwrap();
        let names = Value::List(vec![Value::Str("n0007".into()), Value::Str("n0008".into())]);
        let values = given([("names", names)]);
        let src = query("t.name IN $names");
        let parsed = parse_statement(&src).unwrap();
        let prepared = prepare_statement_with_values(&parsed, &view, &values).unwrap();
        let shown = format!(
            "{:?}{}",
            prepared.physical,
            grax_query::render_plan(&prepared.physical)
        );
        assert!(shown.contains("IndexSeekScan"), "{shown}");
        assert!(!shown.contains("n000"), "{shown}");
        assert_eq!(answer(db, &src, &values).len(), 2);
    });
}

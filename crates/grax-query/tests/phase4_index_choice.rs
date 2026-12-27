//! Which of two indexes a pattern is sought in.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use grax_core::{MemoryGovernor, PropMap, RowBatch, Value};
use grax_query::{
    execute_chunked_into_sink, execute_ddl, parse_statement, prepare_statement,
    prepare_statement_with_values, Caps, ChunkSink,
};
use grax_storage::{Database, QueryReadProduct, RefCatalog, SegmentOutcome, WriteTxn};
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

fn title(write: &WriteTxn<'_>, votes: i64, kind: &str) {
    let label = write.intern_label("Title").unwrap();
    let props = PropMap::from([
        (write.intern_propkey("votes").unwrap(), Value::Int(votes)),
        (
            write.intern_propkey("kind").unwrap(),
            Value::Str(kind.into()),
        ),
    ]);
    write.create_node(vec![label], props).unwrap();
}

/// A database of titles with an index on `kind` and one on `votes`.
fn with_titles(name: &str, check: impl FnOnce(&Database)) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    for i in 0..1000 {
        title(&write, i, if i < COMMON { "movie" } else { "short" });
    }
    write.commit().unwrap();
    for index in ["kind", "votes"] {
        let src = format!("CREATE INDEX ON :Title({index})");
        let view = db.snapshot_read().unwrap();
        let prepared = prepare_statement(&parse_statement(&src).unwrap(), &view).unwrap();
        drop(view);
        let job = execute_ddl(&prepared.physical, db).unwrap().job_id;
        while db.run_index_job_segment(job, 4096).unwrap() == SegmentOutcome::Progressed {}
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
    let seek = &plan[plan.find("IndexSeekScan").expect("an index seek")..];
    let id = &seek[seek.find("PropKeyId(").unwrap() + "PropKeyId(".len()..];
    let id = grax_core::PropKeyId(id[..id.find(')').unwrap()].parse().unwrap());
    grax_storage::Catalog::propkey_name(&RefCatalog::new(view), id)
        .unwrap()
        .unwrap()
}

fn answer(db: &Database, src: &str, values: &HashMap<String, Value>) -> Vec<String> {
    let view = db.snapshot_read().unwrap();
    let prepared =
        prepare_statement_with_values(&parse_statement(src).unwrap(), &view, values).unwrap();
    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let governor = MemoryGovernor::new(1 << 24);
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

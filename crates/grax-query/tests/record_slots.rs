//! The records a statement keeps: what they save, and that they are dropped when it ends,
//! however it ends.

use std::cell::Cell;
use std::collections::HashMap;
use std::num::NonZeroUsize;

use grax_core::{
    CancellationToken, LabelId, MemoryGovernor, PropKeyId, PropMap, RelTypeId, ResultCell,
    RowBatch, Value,
};
use grax_query::{execute_chunked_into_sink, parse_statement, prepare_statement, Caps, ChunkSink};
use grax_storage::{Catalog, Database, RefCatalog, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::NoProfile;

/// Calls the closure on each batch, while the statement is running.
struct During<F: FnMut(RowBatch)>(F);

impl<F: FnMut(RowBatch)> ChunkSink for During<F> {
    fn columns(&mut self, _: Vec<String>) {}

    fn batch(&mut self, batch: RowBatch) {
        (self.0)(batch);
    }
}

/// Counts the label names looked up.
struct CountingLabels<C: Catalog>(C, Cell<u64>);

impl<C: Catalog> Catalog for CountingLabels<C> {
    fn label_id(&self, name: &str) -> Result<Option<LabelId>, StorageError> {
        self.1.set(self.1.get() + 1);
        self.0.label_id(name)
    }
    fn label_name(&self, id: LabelId) -> Result<Option<String>, StorageError> {
        self.0.label_name(id)
    }
    fn reltype_id(&self, name: &str) -> Result<Option<RelTypeId>, StorageError> {
        self.0.reltype_id(name)
    }
    fn reltype_name(&self, id: RelTypeId) -> Result<Option<String>, StorageError> {
        self.0.reltype_name(id)
    }
    fn propkey_id(&self, name: &str) -> Result<Option<PropKeyId>, StorageError> {
        self.0.propkey_id(name)
    }
    fn propkey_name(&self, id: PropKeyId) -> Result<Option<String>, StorageError> {
        self.0.propkey_name(id)
    }
}

#[test]
fn no_record_is_held_after_a_statement_an_early_end_or_an_error() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("record-slots-end").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let k = write.intern_propkey("k").unwrap();
    for i in 1..=8 {
        write
            .create_node(Vec::new(), PropMap::from([(k, Value::Int(i))]))
            .unwrap();
    }
    write.commit().unwrap();

    let view = db.snapshot_read().unwrap();
    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let governor = MemoryGovernor::new(1 << 20);
    let params = HashMap::new();
    // The last statement is cancelled once some rows are out, so it ends with an error. A scan
    // that reads properties holds an iterator while it runs; a sort's rows come after its end.
    for (src, cancelled, scanning) in [
        ("MATCH (n) RETURN n.k", false, true),
        ("MATCH (n) RETURN n.k LIMIT 5", false, true),
        ("MATCH (n) RETURN n.k ORDER BY n.k DESC", false, false),
        ("MATCH (n) RETURN n.k + 1", true, true),
    ] {
        let statement = parse_statement(src).unwrap();
        let prepared = prepare_statement(&statement, &view).unwrap();
        let (mut most, mut open, mut rows) = (0, false, 0);
        let cancel = CancellationToken::new();
        let mut sink = During(|_| {
            most = most.max(topology.read().records_held_for_test());
            open |= topology.read().record_iterator_open_for_test();
            rows += 1;
            if cancelled && rows == 6 {
                cancel.cancel();
            }
        });
        let outcome = execute_chunked_into_sink(
            &prepared.physical,
            &prepared.scopes,
            &topology,
            &RefCatalog::new(&view),
            &params,
            db.database_id(),
            &governor,
            Caps::default(),
            Some(cancel.clone()),
            NonZeroUsize::MIN,
            &NoProfile,
            &mut sink,
        );
        assert_eq!(outcome.is_err(), cancelled, "{src}: {outcome:?}");
        assert!(most > 0, "{src}");
        assert_eq!(open, scanning, "{src}");
        assert!(!topology.read().record_iterator_open_for_test(), "{src}");
        assert_eq!(topology.read().records_held_for_test(), 0, "{src}");
    }
    drop(topology);
    drop(view);
    owned.close().unwrap();
}

#[test]
fn a_node_reached_over_a_relationship_is_read_once_for_its_label_and_property() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("record-slots-far").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let (person, title) = (
        write.intern_label("Person").unwrap(),
        write.intern_label("Title").unwrap(),
    );
    let (acted, directed) = (
        write.intern_reltype("ACTED_IN").unwrap(),
        write.intern_reltype("DIRECTED").unwrap(),
    );
    let key = |name| write.intern_propkey(name).unwrap();
    let (nconst, tconst) = (key("nconst"), key("tconst"));
    let (kind, year, rating) = (key("titleType"), key("startYear"), key("averageRating"));
    let node = |label, props| write.create_node(vec![label], props).unwrap();
    let titles: Vec<_> = (0..10)
        .map(|i| {
            let props = PropMap::from([
                (tconst, Value::Int(i)),
                (kind, Value::Str("movie".into())),
                (year, Value::Int(2001)),
                (rating, Value::Float(5.0)),
            ]);
            node(title, props)
        })
        .collect();
    // One person for each relationship, so no read of one is saved by another.
    let edges = 30;
    for i in 0..edges {
        for ty in [acted, directed] {
            let from = node(person, PropMap::from([(nconst, Value::Int(i))]));
            write
                .create_edge(from, titles[i as usize % 10], ty, PropMap::new())
                .unwrap();
        }
    }
    // And one actor that is not a person, for the label test to leave out.
    let robot = write.intern_label("Robot").unwrap();
    let from = node(robot, PropMap::from([(nconst, Value::Int(edges))]));
    write
        .create_edge(from, titles[0], acted, PropMap::new())
        .unwrap();
    write.commit().unwrap();

    let view = db.snapshot_read().unwrap();
    let governor = MemoryGovernor::new(1 << 20);
    let params = HashMap::new();
    // The titles read are those whose properties the statement asks for. Where the rows are grouped
    // by their person, its key is read after all of them, so its record is asked for again.
    for (src, titles_read, keys_read) in [
        (
            "MATCH (p:Person)-[:DIRECTED]->(t:Title) \
             WITH p.nconst AS person, count(*) AS titles, avg(t.averageRating) AS rating \
             RETURN count(*), sum(titles), max(titles), avg(rating)",
            10,
            edges as u64,
        ),
        (
            "MATCH (p:Person)-[:ACTED_IN]->(t:Title) \
             WITH p.nconst AS person, count(*) AS credits \
             RETURN count(*) AS actors, sum(credits)",
            0,
            edges as u64,
        ),
        (
            "MATCH (p:Person)-[:ACTED_IN]->(t:Title) \
             WHERE t.titleType = 'movie' AND t.startYear >= 2000 \
             WITH DISTINCT p.nconst AS person, t.tconst AS title \
             RETURN person, count(*) AS movies ORDER BY movies DESC, person LIMIT 20",
            10,
            0,
        ),
        (
            "MATCH (p:Person)-[:ACTED_IN]->(t:Title) RETURN count(p.nconst)",
            0,
            0,
        ),
        // A label tested in `WHERE` keeps the record too, and its name is looked up once.
        (
            "MATCH (p)-[:ACTED_IN]->(t:Title) WHERE p:Person RETURN count(p.nconst)",
            0,
            0,
        ),
    ] {
        let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
        let statement = parse_statement(src).unwrap();
        let prepared = prepare_statement(&statement, &view).unwrap();
        let mut rows = Vec::new();
        let before = topology.read().node_reads_for_test();
        let catalog = CountingLabels(RefCatalog::new(&view), Cell::new(0));
        execute_chunked_into_sink(
            &prepared.physical,
            &prepared.scopes,
            &topology,
            &catalog,
            &params,
            db.database_id(),
            &governor,
            Caps::default(),
            None,
            NonZeroUsize::MIN,
            &NoProfile,
            &mut During(|batch| rows.extend(batch.rows().to_vec())),
        )
        .unwrap();
        assert!(!rows.is_empty(), "{src}");
        // Both forms count the persons alone; a test that matched nothing, or everything,
        // would still give one row.
        if src.ends_with("RETURN count(p.nconst)") {
            let count = &rows[0][0];
            assert!(
                matches!(count, ResultCell::Value(Value::Int(n)) if *n == edges),
                "{src}: {count:?}"
            );
        }
        let reads = topology.read().node_reads_for_test() - before;
        let others = u64::from(src.contains("ACTED_IN"));
        assert_eq!(
            reads,
            edges as u64 + others + titles_read + keys_read,
            "{src}"
        );
        let looked_up = u64::from(src.contains("WHERE p:Person"));
        assert_eq!(catalog.1.get(), looked_up, "{src}");
    }
    drop(view);
    owned.close().unwrap();
}

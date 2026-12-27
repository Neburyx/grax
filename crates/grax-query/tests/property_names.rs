//! Property names looked up while a statement executes, counted through the catalog the caller
//! hands in.

use std::cell::RefCell;
use std::collections::HashMap;
use std::num::NonZeroUsize;

use grax_core::{
    LabelId, MemoryGovernor, PropKeyId, PropMap, RelTypeId, ResultCell, RowBatch, Value,
};
use grax_query::{
    execute_chunked_into_sink, parse_statement, prepare_statement, render_plan, Caps, ChunkSink,
};
use grax_storage::{Catalog, Database, RefCatalog, SegmentOutcome, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::NoProfile;

/// Records each property name asked of `inner`.
struct Counting<'a> {
    inner: &'a dyn Catalog,
    asked: RefCell<Vec<String>>,
}

impl Catalog for Counting<'_> {
    fn label_id(&self, name: &str) -> Result<Option<LabelId>, StorageError> {
        self.inner.label_id(name)
    }
    fn label_name(&self, id: LabelId) -> Result<Option<String>, StorageError> {
        self.inner.label_name(id)
    }
    fn reltype_id(&self, name: &str) -> Result<Option<RelTypeId>, StorageError> {
        self.inner.reltype_id(name)
    }
    fn reltype_name(&self, id: RelTypeId) -> Result<Option<String>, StorageError> {
        self.inner.reltype_name(id)
    }
    fn propkey_id(&self, name: &str) -> Result<Option<PropKeyId>, StorageError> {
        self.asked.borrow_mut().push(name.to_string());
        self.inner.propkey_id(name)
    }
    fn propkey_name(&self, id: PropKeyId) -> Result<Option<String>, StorageError> {
        self.inner.propkey_name(id)
    }
}

/// Keeps the rows, and runs `after_first` once the first batch is in.
struct Rows<F: FnMut()> {
    rows: Vec<Vec<ResultCell>>,
    after_first: F,
}

impl<F: FnMut()> ChunkSink for Rows<F> {
    fn columns(&mut self, _: Vec<String>) {}

    fn batch(&mut self, batch: RowBatch) {
        let first = self.rows.is_empty();
        self.rows.extend(batch.into_rows());
        if first {
            (self.after_first)();
        }
    }
}

// The sort has read every node, so no cursor is live and the sink may write.
#[test]
fn a_name_that_appears_between_two_batches_is_read_and_a_found_one_is_asked_once() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("property-names").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let label = write.intern_label("T").unwrap();
    let known = write.intern_propkey("known").unwrap();
    let node = write
        .create_node(vec![label], PropMap::from([(known, Value::Int(1))]))
        .unwrap();

    let statement = parse_statement(
        "MATCH (n:T) WITH n ORDER BY n.known UNWIND [1, 2, 3] AS i RETURN n.known, n.fresh",
    )
    .unwrap();
    let prepared = prepare_statement(&statement, &write.local_read()).unwrap();
    let topology = StoreProductTopology::new(write.local_read());
    let view = write.local_read();
    let inner = RefCatalog::new(&view);
    let catalog = Counting {
        inner: &inner,
        asked: RefCell::default(),
    };
    let governor = MemoryGovernor::new(1 << 20);
    let params = HashMap::new();
    let mut sink = Rows {
        rows: Vec::new(),
        after_first: || {
            let fresh = write.intern_propkey("fresh").unwrap();
            write.set_node_prop(node, fresh, Value::Int(2)).unwrap();
        },
    };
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
        &mut sink,
    )
    .unwrap();

    let cells: Vec<String> = sink.rows.iter().map(|row| format!("{row:?}")).collect();
    let row = |fresh| {
        format!(
            "{:?}",
            [ResultCell::Value(Value::Int(1)), ResultCell::Value(fresh)]
        )
    };
    assert_eq!(
        cells,
        [row(Value::Null), row(Value::Int(2)), row(Value::Int(2))]
    );
    // `known` once; `fresh` until it was found.
    assert_eq!(*catalog.asked.borrow(), ["known", "fresh", "fresh"]);
    drop(sink);
    drop(catalog);
    drop(topology);
    write.rollback();
    owned.close().unwrap();
}

#[test]
fn a_seek_value_from_a_carried_node_is_looked_up_through_the_callers_catalog() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("property-names-seek").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let t = write.intern_label("T").unwrap();
    let q = write.intern_label("Q").unwrap();
    let k = write.intern_propkey("k").unwrap();
    let fresh = write.intern_propkey("fresh").unwrap();
    write
        .create_node(vec![t], PropMap::from([(fresh, Value::Int(9))]))
        .unwrap();
    for value in 1..=3 {
        write
            .create_node(vec![q], PropMap::from([(k, Value::Int(value))]))
            .unwrap();
    }
    write.commit().unwrap();
    let job = db.create_index_named("Q", "k").unwrap().job_id;
    let outcome = db.run_index_job_segment(job, u64::MAX).unwrap();
    assert_eq!(outcome, SegmentOutcome::Completed);

    let statement =
        parse_statement("MATCH (a:T) WITH max(a) AS x MATCH (b:Q {k: x.fresh}) RETURN b.k")
            .unwrap();
    let view = db.snapshot_read().unwrap();
    let prepared = prepare_statement(&statement, &view).unwrap();
    let plan = render_plan(&prepared.physical).to_string();
    assert!(plan.contains("IndexSeekScan"), "{plan}");
    let inner = RefCatalog::new(&view);
    let catalog = Counting {
        inner: &inner,
        asked: RefCell::default(),
    };
    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let governor = MemoryGovernor::new(1 << 20);
    let params = HashMap::new();
    let mut sink = Rows {
        rows: Vec::new(),
        after_first: || {},
    };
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
        &mut sink,
    )
    .unwrap();

    // The seek finds nothing, so no filter or projection runs: only the seek's value asks.
    assert!(sink.rows.is_empty());
    assert_eq!(*catalog.asked.borrow(), ["fresh"]);
    drop(catalog);
    drop(topology);
    drop(view);
    owned.close().unwrap();
}

//! The records a statement keeps are dropped when it ends, however it ends.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use grax_core::{CancellationToken, MemoryGovernor, PropMap, RowBatch, Value};
use grax_query::{execute_chunked_into_sink, parse_statement, prepare_statement, Caps, ChunkSink};
use grax_storage::{Database, RefCatalog};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::NoProfile;

/// Calls the closure on each batch, while the statement is running.
struct During<F: FnMut()>(F);

impl<F: FnMut()> ChunkSink for During<F> {
    fn columns(&mut self, _: Vec<String>) {}

    fn batch(&mut self, _: RowBatch) {
        (self.0)();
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
        let mut sink = During(|| {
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

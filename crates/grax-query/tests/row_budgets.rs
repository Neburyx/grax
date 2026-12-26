//! A large value inside its budget: statements whose row is held only as often as it is charged.
//! The budget is what is left of the database's own governor, which the write's staged bytes are
//! charged to as well.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::mem::size_of;

use grax_core::{MemoryOwner, PropMap, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_write, lower_physical, lower_statement, parse_statement,
    push_down_filters, select_seed_and_order, BoundStatement, ExecError, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::{Caps, EvalCell};

const ITEMS: usize = 1000;
const LEN: usize = 1000;
/// The charge of the list collected from `ITEMS` strings of `LEN` bytes.
const LIST: usize = ITEMS * (size_of::<EvalCell>() + LEN);

/// Runs `src` with `budget` bytes of the database's governor left, and rolls back any write.
fn run(db: &Database, src: &str, budget: usize, writes: bool) -> Result<(), ExecError> {
    let parsed = parse_statement(src).expect("parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("bind");
    let logical = lower_statement(&bound);
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
        match &bound.statement {
            BoundStatement::Query(q) => q
                .segments
                .iter()
                .map(|s| (s.scope.clone(), s.carried.clone()))
                .unzip(),
            _ => (Vec::new(), Vec::new()),
        };
    let pushed = push_down_filters(logical, &scopes);
    let gov = db.governor().clone();
    let free = gov.cap() - gov.in_use();
    let _filler = gov
        .try_reserve(MemoryOwner::Query, free - budget)
        .expect("fill");
    let params = HashMap::new();
    if writes {
        let w = db.begin_write().unwrap();
        let result = {
            let view = w.local_read();
            let stats = StoreGraphStats::new(&view);
            let index = PropIndex::new(&view);
            let seeded =
                select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan");
            let physical = lower_physical(seeded, &index);
            let topo = StoreProductTopology::new(w.local_read());
            execute_write(
                &physical,
                &scopes,
                &topo,
                &w.catalog(),
                &w,
                &params,
                db.database_id(),
                &gov,
                Caps::default(),
                None,
                None,
            )
            .map(drop)
        };
        w.rollback();
        result
    } else {
        let view = db.snapshot_read().unwrap();
        let stats = StoreGraphStats::new(&view);
        let index = PropIndex::new(&view);
        let seeded =
            select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan");
        let physical = lower_physical(seeded, &index);
        let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
        execute(
            &physical,
            &scopes,
            &topo,
            &db.catalog().unwrap(),
            &params,
            db.database_id(),
            &gov,
            Caps::default(),
        )
        .map(drop)
    }
}

/// `ITEMS` nodes labelled `P` with a string each, and one labelled `Big` with a single string as
/// long as all of theirs.
fn seeded(name: &str, body: impl FnOnce(&Database)) {
    let target = TemporaryDatabaseTarget::reserve(name).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let small = w.intern_label("P").unwrap();
    let big = w.intern_label("Big").unwrap();
    let key = w.intern_propkey("s").unwrap();
    w.commit().unwrap();
    let node = |label, len| {
        let mut props = PropMap::new();
        props.insert(key, Value::Str("x".repeat(len)));
        db.create_node(vec![label], props).expect("node");
    };
    for _ in 0..ITEMS {
        node(small, LEN);
    }
    node(big, ITEMS * LEN);
    body(db);
}

/// The input's copy, the buffered row and the evaluated value, then the staged bytes beside two
/// frames: never more than three and a half times the list.
#[test]
fn a_create_storing_a_large_value_fits_the_copies_it_holds() {
    seeded("budget-create-store", |db| {
        let src = "MATCH (n:P) WITH collect(n.s) AS xs CREATE (:T {v: xs})";
        run(db, src, 3 * LIST + LIST / 2, true).expect("inside the budget");
    });
}

#[test]
fn two_writes_beside_a_large_value_fit_two_copies() {
    seeded("budget-two-writes", |db| {
        for src in [
            "MATCH (n:P) WITH collect(n.s) AS xs CREATE (:T) CREATE (:U)",
            "MATCH (n:P) WITH collect(n.s) AS xs CREATE (:T) CREATE (:U) CREATE (:V)",
        ] {
            run(db, src, 2 * LIST + LIST / 2, true).expect("inside the budget");
        }
    });
}

/// The row in the frame and the result: the sort's key is gone once the row has left it.
#[test]
fn an_ordered_large_value_is_returned_within_two_copies() {
    seeded("budget-return-ordered", |db| {
        let src = "MATCH (n:Big) RETURN n.s AS xs ORDER BY xs";
        let value = ITEMS * LEN;
        run(db, src, 2 * value + value / 2, false).expect("inside the budget");
    });
}

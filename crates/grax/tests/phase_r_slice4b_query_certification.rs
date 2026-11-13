//! Phase R Slice 4, sub-slice 4b, Story 3 (RDB-R-BR05/F04, AC1): executable, end-to-end
//! confirmation that the compiled `grax-query` route's batched `CREATE` ingest path stays
//! mutation-only and never itself encounters 4a's typed bulk-ingest guard, even across multiple
//! internal chunk boundaries. `grax-traverse`'s own
//! `control_tests::batched_create_matches_streaming_across_chunk_boundaries` already proves
//! chunking *correctness* directly against `grax-traverse`; this proves the same path is reachable
//! and read-free when driven by a real compiled query, which is the audit evidence AC1 requires.
//!
//! Deliberately does **not** use `Session::run_unwind_rows` (as
//! `phase6b_slice4i_unwind_rows.rs` does): that helper always calls the *controlled* execution
//! path with a caller-supplied `CancellationToken`, and `Create::next`
//! (`crates/grax-traverse/src/create.rs`) only takes the batched/chunked path when *no* control
//! context is attached at all (`ctx.cancel.is_none() && ctx.deadline.is_none()`) -- regardless of
//! whether that token is ever actually triggered. Using `run_unwind_rows` here would silently
//! exercise the per-row streaming path instead, proving nothing about batching. `Session::run`
//! (the plain, uncontrolled entry point `grax`'s own read helpers below already use) attaches no
//! control context at all, so the same `UNWIND $rows AS r CREATE (...)` shape genuinely reaches
//! `Create`'s batched path through it.

use std::collections::HashMap;

use grax::{Database, Value};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn schema(db: &Database) {
    let w = db.storage().begin_write().unwrap();
    w.intern_label("Person").unwrap();
    w.intern_propkey("key").unwrap();
    w.commit().unwrap();
}

fn person_count(db: &Database) -> usize {
    db.session()
        .run("MATCH (p:Person) RETURN p", HashMap::new())
        .unwrap()
        .rows
        .len()
}

fn persisted_keys(db: &Database) -> Vec<i64> {
    let rs = db
        .session()
        .run("MATCH (p:Person) RETURN p.key", HashMap::new())
        .unwrap();
    let mut out: Vec<i64> = rs
        .rows
        .iter()
        .map(|row| match &row[0] {
            grax::ResultCell::Value(Value::Int(n)) => *n,
            other => panic!("expected an Int key, got {other:?}"),
        })
        .collect();
    out.sort_unstable();
    out
}

/// A single, *uncontrolled* `UNWIND $rows AS r CREATE (:Person {key: r})` statement with more
/// rows than `grax_traverse::create::CHUNK_ROWS` (4096) -- so its batched ingest necessarily spans
/// exactly three internal `WriteTxn::ingest()` chunks (4096 + 4096 + 808 = 9000) -- completes
/// successfully through the full compiled query stack, with every row's value landing exactly
/// once, none dropped, duplicated, or corrupted across a chunk boundary. Success here is the
/// proof this pass needs: had the compiled route's ingest closure ever itself triggered
/// `StorageError::BulkIngestActive` or the counter-poisoning rejection, this statement would have
/// failed instead.
#[test]
fn compiled_query_batched_create_spans_multiple_chunks_and_stays_mutation_only() {
    const CHUNK_ROWS: i64 = 4096;
    const ROW_COUNT: i64 = 2 * CHUNK_ROWS + 808; // exactly three chunks: 4096 + 4096 + 808 = 9000

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("multi-chunk-create").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let rows: Vec<Value> = (0..ROW_COUNT).map(Value::Int).collect();
    let mut params = HashMap::with_capacity(1);
    params.insert("rows".to_string(), Value::List(rows));
    db.session()
        .run("UNWIND $rows AS r CREATE (:Person {key: r})", params)
        .expect("a batchable, multi-chunk CREATE must commit successfully end to end");

    assert_eq!(
        person_count(db),
        ROW_COUNT as usize,
        "every row must create exactly one node -- no chunk boundary may drop or duplicate one"
    );
    let expected: Vec<i64> = (0..ROW_COUNT).collect();
    assert_eq!(
        persisted_keys(db),
        expected,
        "every row's own value must land on exactly one node, uncorrupted"
    );

    owned.close().unwrap();
}

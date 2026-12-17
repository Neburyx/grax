//! Core-P6B Slice 1, sub-slice 1c, Story 4 gate: atomic/durable exact-set proof for the two-anchor
//! `ApplySeek`/`Create` path (Stories 1-3) through a real redb failure harness. Proof-only, reason
//! (b): a successful many-x-many statement commits atomically and remains exact after close/reopen;
//! a mid-mutation logical-limit rollback and a durable redb commit failure each leave none of their
//! relationship set durable. This file keeps no shared test-support module with
//! `phase6b_slice1.rs`/`phase6c_slice1.rs` (established per-file convention in this crate); every
//! helper it needs is its own copy.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{CancellationToken, Deadline, MemoryGovernor, MemoryOwner};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_write_and_commit, execute_write_and_commit_with,
    lower_physical, lower_statement, parse_statement, push_down_filters, select_seed_and_order,
    BindError, BoundParsedStatement, BoundStatement, ExecError, ResultSet, Slot,
};
use grax_storage::{
    Catalog, Database, FaultPlan, StorageError, StoreGraphStats, TopologyReadProduct, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;

/// `(EdgeSnapshot, driving_node_id, applied_node_id, driving_tag, applied_tag)` -- the shape both
/// `read_r_edges` and the durable-commit-failure leg's own pre-commit capture mapper collect into.
type StagedEdge = (
    grax_core::EdgeSnapshot,
    grax_core::NodeId,
    grax_core::NodeId,
    i64,
    i64,
);

/// Interns the label/propkeys/reltype this file's own fixtures need, exactly once, up front --
/// including the relationship type, so every adjacency/endpoint-pair-index check below is a real
/// read (never `BoundRelType::Unknown` -> a vacuously-empty `EmptyScan`; see `phase6c_slice1.rs`'s
/// own Story 3 round-3/4 review history for why this matters).
fn schema(db: &Database) {
    let w = db.begin_write().unwrap();
    w.intern_label("Person").unwrap();
    w.intern_propkey("key").unwrap();
    w.intern_propkey("tag").unwrap();
    w.intern_reltype("R").unwrap();
    w.commit().unwrap();
}

fn bind_only(db: &Database, src: &str) -> Result<BoundParsedStatement, BindError> {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    bind_statement(&parsed, &catalog)
}

fn scopes_and_carried(
    bound: &BoundParsedStatement,
) -> (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) {
    match &bound.statement {
        BoundStatement::Query(q) => q
            .segments
            .iter()
            .map(|s| (s.scope.clone(), s.carried.clone()))
            .unzip(),
        _ => (Vec::new(), Vec::new()),
    }
}

/// Plans and executes `src` as a **write** statement against a fresh `WriteTxn`, committing only on
/// success -- `execute_write_and_commit` owns the whole commit/rollback lifecycle. `gov` is
/// caller-supplied so a test can size it deliberately (mirrors `phase6c_slice1.rs`'s identically
/// named/shaped helper, copied rather than shared per this crate's own convention).
fn run_write_and_commit_with(
    db: &Database,
    src: &str,
    gov: &MemoryGovernor,
) -> Result<ResultSet, ExecError> {
    let bound = bind_only(db, src).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let w = db.begin_write().unwrap();
    let view = w.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let catalog = db.catalog().unwrap();
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    execute_write_and_commit(
        &physical,
        &scopes,
        w,
        &HashMap::new(),
        db.database_id(),
        gov,
        Caps::default(),
        None,
        None,
    )
}

fn run_write_and_commit(db: &Database, src: &str) -> Result<ResultSet, ExecError> {
    let gov = MemoryGovernor::new(1 << 20);
    run_write_and_commit_with(db, src, &gov)
}

/// Like `run_write_and_commit_with`, but additionally invokes `capture` on the drive's own
/// `ResultSet` and read-only `Catalog` -- via `execute_write_and_commit_with`'s own documented
/// contract ("The mapper is invoked exactly once after a successful drive and before commit").
/// This lets a caller observe exactly what was staged even when the commit itself later fails:
/// `execute_write_and_commit_with`'s own mapped return value is discarded whenever the overall
/// call returns `Err` (the commit failed after the mapper already ran), so `capture` must record
/// what it needs through interior mutability (a `RefCell` the caller owns and inspects afterward),
/// not through this function's own `Result`.
fn run_write_and_commit_with_capture(
    db: &Database,
    src: &str,
    gov: &MemoryGovernor,
    capture: impl FnOnce(&ResultSet, &dyn Catalog),
) -> Result<ResultSet, ExecError> {
    let bound = bind_only(db, src).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let w = db.begin_write().unwrap();
    let view = w.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let catalog = db.catalog().unwrap();
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    execute_write_and_commit_with(
        &physical,
        &scopes,
        w,
        &HashMap::new(),
        db.database_id(),
        gov,
        Caps::default(),
        None,
        None,
        capture,
    )
    .map(|(rs, ())| rs)
}

fn seed_persons_tagged(db: &Database, key: i64, tags: &[i64]) {
    for &tag in tags {
        run_write_and_commit(db, &format!("CREATE (:Person {{key: {key}, tag: {tag}}})"))
            .expect("seed ok");
    }
}

/// The exact `(driving_tag, applied_tag)` multiset a real many-x-many `CREATE` between these two
/// seeded sets must produce -- reused, unmodified logic from `phase6c_slice1.rs`'s own oracle.
fn reference_cross_product(driving_tags: &[i64], applied_tags: &[i64]) -> Vec<(i64, i64)> {
    let mut out: Vec<(i64, i64)> = driving_tags
        .iter()
        .flat_map(|&d| applied_tags.iter().map(move |&a| (d, a)))
        .collect();
    out.sort_unstable();
    out
}

/// A genuinely **read-only** run: no `WriteTxn`, no commit at all, over a `SnapshotRead`.
/// Deliberately separate from `run_write_and_commit` -- reusing the write path for a plain `MATCH`
/// would still call `WriteTxn::commit()` at the end (redb's own `commit_seq` advances on every
/// `commit()` call regardless of whether anything was actually mutated), silently inflating
/// `commit_seq` and this file's own governor-restoration baselines for every read this file issues.
fn run(db: &Database, src: &str) -> Result<ResultSet, ExecError> {
    let bound = bind_only(db, src).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let catalog = db.catalog().unwrap();
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    execute(
        &physical,
        &scopes,
        &topo,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    )
}

fn read_pairs(db: &Database, src: &str) -> Vec<(i64, i64)> {
    let rs = run(db, src).unwrap_or_else(|e| panic!("read must succeed for {src:?}: {e:?}"));
    let mut out: Vec<(i64, i64)> = (0..rs.rows.len())
        .map(|r| {
            let a = int_at(&rs, r, 0);
            let b = int_at(&rs, r, 1);
            (a, b)
        })
        .collect();
    out.sort_unstable();
    out
}

fn int_at(rs: &ResultSet, r: usize, c: usize) -> i64 {
    use grax_core::{ResultCell, Value};
    match &rs.rows[r][c] {
        ResultCell::Value(Value::Int(n)) => *n,
        other => panic!("row {r} col {c}: expected Int, got {other:?}"),
    }
}

/// The sole FI-03 setup site (Phase R Slice 6 sub-slice 6b): a fresh database with an
/// armed-on-demand fault plan. Both the success-path and durable-commit-failure tests below call
/// this -- the one neutral constructor/builder-call site for FI-03.
fn open_backend(
    authority: &TemporaryCleanupAuthority,
) -> (OwnedTemporaryDatabase<Database>, FaultPlan) {
    let plan = FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    (owned, plan)
}

/// Every `MemoryOwner` variant, mirroring `phase5_statement.rs`'s own `ALL_MEMORY_OWNERS` exactly
/// (all 14, not a narrowed subset) -- "snapshot total and per-owner governor usage" applies to this
/// story's own real-commit-failure leg exactly as it did to Story 3's resource-rejection legs.
const ALL_MEMORY_OWNERS: [MemoryOwner; 14] = [
    MemoryOwner::StoreCache,
    MemoryOwner::Dictionaries,
    MemoryOwner::Logging,
    MemoryOwner::ServerChannels,
    MemoryOwner::Query,
    MemoryOwner::OutputChannel,
    MemoryOwner::CacheBuild,
    MemoryOwner::WriteOverlay,
    MemoryOwner::EffectSet,
    MemoryOwner::EagerFrontier,
    MemoryOwner::DetachStaging,
    MemoryOwner::JobStaging,
    MemoryOwner::WriteWaiter,
    MemoryOwner::Unwind,
];

fn governor_snapshot(governor: &MemoryGovernor) -> (usize, [usize; 14]) {
    (
        governor.in_use(),
        std::array::from_fn(|i| governor.in_use_by(ALL_MEMORY_OWNERS[i])),
    )
}

fn assert_governor_restored(
    governor: &MemoryGovernor,
    baseline: (usize, [usize; 14]),
    context: &str,
) {
    let now = governor_snapshot(governor);
    assert_eq!(
        now.0, baseline.0,
        "{context}: MemoryGovernor total bytes must be exactly restored"
    );
    for (i, owner) in ALL_MEMORY_OWNERS.iter().enumerate() {
        assert_eq!(
            now.1[i], baseline.1[i],
            "{context}: MemoryOwner::{owner:?} bytes must be exactly restored"
        );
    }
}

/// After a failed durable commit the write lane's permit was released: a deadline-bounded
/// `begin_write_controlled` is never left waiting for it. What that next write then meets is the
/// engine's. redb poisons the handle, so it is refused with `Io`. RocksDB does not, so it succeeds,
/// sees no `weight` key, no relationship and only `nodes` nodes, and commits. Returns the
/// `commit_seq` a reopened database must show. Mirrors `phase5_statement.rs`'s own helper.
#[cfg_attr(feature = "backend-redb", allow(unused_variables))]
fn assert_write_lane_after_failed_commit(db: &Database, base_seq: u64, nodes: u64) -> u64 {
    let token = CancellationToken::new();
    let deadline = Deadline::after(std::time::Duration::from_secs(5));
    let next = db.begin_write_controlled(&token, Some(deadline));
    if matches!(next, Err(StorageError::DeadlineExceeded)) {
        panic!(
            "the failed transaction leaked its write-gate permit (begin_write_controlled timed \
             out acquiring the lane)"
        );
    }
    #[cfg(feature = "backend-redb")]
    match next {
        Err(StorageError::Io(_)) => base_seq,
        Ok(w) => {
            w.rollback();
            panic!("begin_write unexpectedly succeeded on a poisoned handle");
        }
        Err(other) => panic!("expected Io from the poisoned redb handle, got {other:?}"),
    }
    #[cfg(feature = "backend-rocksdb")]
    {
        let w = next.unwrap_or_else(|error| panic!("the next write must succeed: {error:?}"));
        assert!(w.catalog().propkey_id("weight").unwrap().is_none());
        assert_eq!(db.node_count().unwrap(), nodes);
        assert_eq!(db.edge_count().unwrap(), 0);
        assert!(read_r_pairs(db).is_empty());
        assert_eq!(
            w.commit().unwrap(),
            base_seq + 1,
            "the next write is the first commit since the failed one"
        );
        base_seq + 1
    }
}

/// The in-process handle invariants that must hold after any failed attempt, poisoned or not: no
/// scheduler wake, no leaked write-txn registration, no queued-waiter permit/reservation. Mirrors
/// `phase5_statement.rs`'s own `assert_no_wake_or_leaked_writer_05f4` exactly.
fn assert_no_wake_or_leaked_writer(db: &Database, before_wakes: u64) {
    assert_eq!(
        db.post_commit_wake_count(),
        before_wakes,
        "a failed statement never wakes the scheduler"
    );
    assert!(
        !db.write_txn_active(),
        "the failed write txn was unregistered (no leaked registry entry)"
    );
    assert_eq!(
        db.write_waiter_count(),
        0,
        "no writer left queued on the shared lane"
    );
    assert_eq!(
        db.write_waiter_reserved_bytes(),
        0,
        "no queued-waiter reservation left charged on the governor"
    );
    // This file never holds a snapshot product open across a test boundary -- every one it
    // opens (via `run`'s own transient snapshot) is dropped before returning. So a failed statement
    // must leave zero currently-registered read handles too (the division's own "writer/read/
    // cursor/reservation cleanup" requirement names read cleanup explicitly, not just the write
    // lane).
    assert_eq!(
        db.open_read_txn_count(),
        0,
        "no read handle left registered after a failed statement"
    );
}

/// Every relationship's `(driving_tag, applied_tag)` pair, read via ordinary outgoing `MATCH`.
fn read_r_pairs(db: &Database) -> Vec<(i64, i64)> {
    read_pairs(db, "MATCH (a:Person)-[:R]->(b:Person) RETURN a.tag, b.tag")
}

/// The same set read via the *incoming* direction -- must be identical to `read_r_pairs`'s own
/// result (both adjacency directions observable for the same committed edges).
fn read_r_pairs_incoming(db: &Database) -> Vec<(i64, i64)> {
    read_pairs(db, "MATCH (b:Person)<-[:R]-(a:Person) RETURN a.tag, b.tag")
}

/// Every `:R` edge from a `:Person{key: driving_key}` to a `:Person{key: applied_key}`, fully
/// hydrated as `(EdgeSnapshot, driving_node_id, applied_node_id, driving_tag, applied_tag)` -- not
/// merely projected scalar tags. Lets callers prove the *stored* `id`/`ty`/`src`/`dst`/`props`
/// (the division's own explicit "(edge id, src, dst, type, properties)" requirement), not just that
/// some row with matching endpoint tags exists.
fn read_r_edges(db: &Database, driving_key: i64, applied_key: i64) -> Vec<StagedEdge> {
    use grax_core::ResultCell;
    let src = format!(
        "MATCH (a:Person {{key: {driving_key}}})-[r:R]->(b:Person {{key: {applied_key}}}) \
         RETURN r, a, b, a.tag, b.tag"
    );
    let rs = run(db, &src).unwrap_or_else(|e| panic!("read must succeed for {src:?}: {e:?}"));
    rs.rows
        .iter()
        .enumerate()
        .map(|(r, row)| {
            let edge = match &row[0] {
                ResultCell::Edge(e) => e.clone(),
                other => panic!("expected an Edge, got {other:?}"),
            };
            let a = match &row[1] {
                ResultCell::Node(n) => n.id,
                other => panic!("expected a Node, got {other:?}"),
            };
            let b = match &row[2] {
                ResultCell::Node(n) => n.id,
                other => panic!("expected a Node, got {other:?}"),
            };
            let a_tag = int_at(&rs, r, 3);
            let b_tag = int_at(&rs, r, 4);
            (edge, a, b, a_tag, b_tag)
        })
        .collect()
}

/// Exact, variant-aware value equality. `Value` deliberately has no derived `PartialEq` (P0A
/// value-semantics: `Int(1)` must not `==` `Float(1.0)`, `NaN` must not `!=` `NaN` in the wrong
/// places). `grax_core::cmp::group_eq` exists for *grouping*/`DISTINCT` semantics and deliberately
/// treats `Int(1)` and `Float(1.0)` as equal -- too weak for this file's own "stored properties
/// match exactly" claim, which must reject a wrong-variant regression (e.g. a `weight` stored as
/// `Float(7.0)` instead of the literal `Int(7)` that was written). `Float` compares by bit pattern
/// (not `==`) so this stays a total, panic-free function even over `NaN`.
fn values_exactly_equal(a: &grax_core::Value, b: &grax_core::Value) -> bool {
    use grax_core::Value::{Bool, Bytes, Float, Int, List, Map, Null, Str};
    match (a, b) {
        (Null, Null) => true,
        (Bool(x), Bool(y)) => x == y,
        (Int(x), Int(y)) => x == y,
        (Float(x), Float(y)) => x.to_bits() == y.to_bits(),
        (Str(x), Str(y)) => x == y,
        (Bytes(x), Bytes(y)) => x == y,
        (List(x), List(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| values_exactly_equal(p, q))
        }
        (Map(x), Map(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y.iter())
                    .all(|((k1, v1), (k2, v2))| k1 == k2 && values_exactly_equal(v1, v2))
        }
        _ => false,
    }
}

/// Asserts one `EdgeSnapshot`'s own `ty`/`src`/`dst`/`props` against expectations. Shared by both the
/// post-commit full-record proof (`assert_full_edge_records`, which additionally cross-checks a live
/// direct `TopologyReadProduct::pair`) and the durable-commit-failure leg's own pre-commit
/// staged-set proof (which
/// cannot open a fresh snapshot product -- the commit has not happened yet -- but can still validate the
/// `EdgeSnapshot` the drive itself already produced).
fn assert_edge_record_matches(
    edge: &grax_core::EdgeSnapshot,
    a_id: grax_core::NodeId,
    b_id: grax_core::NodeId,
    rel_type_id: grax_core::RelTypeId,
    expect_propmap: &BTreeMap<grax_core::PropKeyId, grax_core::Value>,
) {
    assert_eq!(edge.ty, rel_type_id, "stored edge type must be R");
    assert_eq!(
        edge.src, a_id,
        "stored src must equal the resolved driving node id"
    );
    assert_eq!(
        edge.dst, b_id,
        "stored dst must equal the resolved applied node id"
    );
    let got_keys: BTreeSet<_> = edge.props.keys().collect();
    let expect_keys: BTreeSet<_> = expect_propmap.keys().collect();
    assert_eq!(
        got_keys, expect_keys,
        "stored edge propkey set must match exactly"
    );
    for (k, expected_v) in expect_propmap {
        let got_v = &edge.props[k];
        assert!(
            values_exactly_equal(got_v, expected_v),
            "stored edge property {k:?} must equal {expected_v:?} exactly, got {got_v:?}"
        );
    }
}

/// Builds the `PropKeyId -> Value::Int` map `assert_edge_record_matches` expects, interning-checked
/// against `db`'s own catalog.
fn expect_int_propmap(
    db: &Database,
    expect_props: &[(&str, i64)],
) -> BTreeMap<grax_core::PropKeyId, grax_core::Value> {
    let cat = db.catalog().unwrap();
    expect_props
        .iter()
        .map(|(name, v)| {
            let id = cat
                .propkey_id(name)
                .unwrap()
                .unwrap_or_else(|| panic!("propkey {name:?} must be interned"));
            (id, grax_core::Value::Int(*v))
        })
        .collect()
}

/// Full-record proof of the exact `(edge id, src, dst, type, properties)` set the division's own
/// text names explicitly, plus a *positive* endpoint-pair-index cross-check -- not merely the
/// negative "must be empty" shape `assert_no_r_relationship_exists` already establishes. Checks, for
/// every returned edge: its id is unique across the whole set (no duplicate/aliased edge); its
/// `ty`/`src`/`dst`/`props` via `assert_edge_record_matches`; and a direct
/// `TopologyReadProduct::pair` lookup
/// shows exactly that edge id through `OUT_PAIR` in both orientations (the incoming probe swaps
/// `(from, into)` before scanning the one physical table). Finally asserts the resulting
/// `(driving_tag, applied_tag)` multiset matches `expected`
/// exactly.
fn assert_full_edge_records(
    db: &Database,
    driving_key: i64,
    applied_key: i64,
    expected_pairs: &[(i64, i64)],
    expect_props: &[(&str, i64)],
) {
    let rel_type_id = {
        let cat = db.catalog().unwrap();
        cat.reltype_id("R")
            .unwrap()
            .expect("R is pre-interned by schema()")
    };
    let expect_propmap = expect_int_propmap(db, expect_props);

    let edges = read_r_edges(db, driving_key, applied_key);
    let view = db.snapshot_read().unwrap();
    let mut ids = BTreeSet::new();
    let mut got_pairs: Vec<(i64, i64)> = Vec::new();
    for (edge, a_id, b_id, a_tag, b_tag) in &edges {
        assert!(
            ids.insert(edge.id),
            "duplicate edge id {:?} in the returned R set",
            edge.id
        );
        assert_edge_record_matches(edge, *a_id, *b_id, rel_type_id, &expect_propmap);

        let out = view
            .pair(a_id.get(), b_id.get(), Some(rel_type_id.get()), true)
            .unwrap();
        assert_eq!(
            out,
            vec![(edge.id.get(), rel_type_id.get())],
            "OUT_PAIR must show exactly this edge for {a_id:?}->{b_id:?}"
        );
        let inc = view
            .pair(b_id.get(), a_id.get(), Some(rel_type_id.get()), false)
            .unwrap();
        assert_eq!(
            inc,
            vec![(edge.id.get(), rel_type_id.get())],
            "the incoming probe must show exactly this edge for {a_id:?}->{b_id:?}"
        );

        got_pairs.push((*a_tag, *b_tag));
    }
    got_pairs.sort_unstable();
    assert_eq!(
        got_pairs, expected_pairs,
        "exact (driving_tag, applied_tag) multiset"
    );
}

/// The ids of every seeded `:Person` node with the given `key`, via a real `MATCH`.
fn node_ids(db: &Database, key: i64) -> Vec<grax_core::NodeId> {
    use grax_core::ResultCell;
    let rs = run(db, &format!("MATCH (n:Person {{key: {key}}}) RETURN n")).expect("read node ids");
    rs.rows
        .into_iter()
        .map(|row| match &row[0] {
            ResultCell::Node(n) => n.id,
            other => panic!("expected a Node, got {other:?}"),
        })
        .collect()
}

/// Asserts zero relationships exist between any driving/applied node pair, via both `MATCH`
/// adjacency directions, the public `reltype_count` statistics counter, **and** a direct raw
/// `TopologyReadProduct::pair` check over `OUT_PAIR` in both orientations (the genuine
/// endpoint-pair-index proof -- an
/// ordinary `MATCH` here, with no property index on `key`, lowers to `Expand` over base adjacency,
/// never `ExpandInto`/`edges_between`, so it alone does not exercise the pair index; see
/// `phase6c_slice1.rs`'s own Story 3 round-4 review history).
///
/// Takes the exact endpoint-id sets the caller already resolved (rather than re-resolving them via
/// `node_ids` internally), for two reasons: (1) it lets the same caller reuse the identical ids both
/// immediately after a failed attempt and again after a full close/reopen, directly proving node
/// identity survived rather than merely re-deriving *some* node set each time; (2) a caller-supplied,
/// asserted-nonempty id set means the nested pair-probe loops below cannot silently execute
/// zero iterations and vacuously "pass".
fn assert_no_r_relationship_exists(
    db: &Database,
    driving_ids: &[grax_core::NodeId],
    applied_ids: &[grax_core::NodeId],
) {
    assert!(
        !driving_ids.is_empty(),
        "the pair-index negative proof must scan at least one driving-side node id"
    );
    assert!(
        !applied_ids.is_empty(),
        "the pair-index negative proof must scan at least one applied-side node id"
    );
    assert!(
        read_r_pairs(db).is_empty(),
        "no outgoing R relationship may exist"
    );
    assert!(
        read_r_pairs_incoming(db).is_empty(),
        "no incoming R relationship may exist"
    );
    let cat = db.catalog().unwrap();
    let rel_type_id = cat
        .reltype_id("R")
        .unwrap()
        .expect("R is pre-interned by schema()");
    assert_eq!(
        db.reltype_count(rel_type_id).unwrap(),
        0,
        "the public reltype_count statistics counter must show zero R edges"
    );
    let view = db.snapshot_read().unwrap();
    for &a in driving_ids {
        for &b in applied_ids {
            assert!(
                view.pair(a.get(), b.get(), Some(rel_type_id.get()), true)
                    .unwrap()
                    .is_empty(),
                "OUT_PAIR must show no {a:?}->{b:?} R edge"
            );
            assert!(
                view.pair(b.get(), a.get(), Some(rel_type_id.get()), false)
                    .unwrap()
                    .is_empty(),
                "the incoming probe must show no {a:?}->{b:?} R edge"
            );
        }
    }
}

// ================================================================================================
// Leg 1: a successful many-x-many statement commits atomically and remains exact after close and a
// normal (non-injected-backend) reopen.
// ================================================================================================

#[test]
fn many_to_many_bridge_commits_atomically_and_survives_reopen() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("success-reopen").unwrap());
    let (owned, _plan) = open_backend(&authority);
    let db = owned.handle();
    schema(db);
    seed_persons_tagged(db, 1, &[10, 11, 12]);
    seed_persons_tagged(db, 2, &[20, 21]);

    let base_seq = db.commit_seq().unwrap();
    run_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)",
    )
    .expect("many-x-many bridge must execute");

    // Exactly one commit_seq advance: the whole composed 3x2=6 set applies in one Mutation
    // Coordinator commit (ADR-012), not one per relationship.
    assert_eq!(
        db.commit_seq().unwrap(),
        base_seq + 1,
        "the whole composed set must commit in exactly one storage commit"
    );

    let expected = reference_cross_product(&[10, 11, 12], &[20, 21]);
    // Scoped so the `StoreCatalog`'s own internal `'static` snapshot (an `Arc<DatabaseInner>`
    // clone -- see `Database::catalog`'s own doc comment) drops immediately, not at the end of
    // this function: left un-scoped, it would still be alive past `drop(db)` below and make the
    // subsequent `Database::open(&path)` fail with `DatabaseBusy` (the advisory `PathLock` is held
    // by every live clone of the same `Arc<DatabaseInner>`, not just the `Database` binding itself).
    let rel_type_id = {
        let cat = db.catalog().unwrap();
        cat.reltype_id("R")
            .unwrap()
            .expect("R is pre-interned by schema()")
    };
    let assert_exact_state = |db: &Database| {
        assert_eq!(db.edge_count().unwrap(), 6, "exactly the 3x2 composed set");
        assert_eq!(db.node_count().unwrap(), 5, "no dangling node was created");
        assert_eq!(
            db.reltype_count(rel_type_id).unwrap(),
            6,
            "the public reltype_count statistics counter must show exactly 6 R edges"
        );
        assert_eq!(read_r_pairs(db), expected, "exact outgoing pair set");
        assert_eq!(
            read_r_pairs_incoming(db),
            expected,
            "exact incoming pair set (both adjacency directions observable)"
        );
        // The division's own explicit "(edge id, src, dst, type, properties)" requirement, plus a
        // *positive* endpoint-pair-index cross-check (not merely the negative "must be empty" shape
        // the rollback/failure legs establish).
        assert_full_edge_records(db, 1, 2, &expected, &[]);
    };
    // The division's own text: "a pre-close read alone is insufficient" -- check before *and* after
    // a full close/reopen.
    assert_exact_state(db);

    drop(owned);
    let reopened = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    assert_eq!(reopened.handle().commit_seq().unwrap(), base_seq + 1);
    assert_exact_state(reopened.handle());
    reopened.close().unwrap();
}

// ================================================================================================
// Leg 2: a mid-mutation `WriteLimits`-triggered rollback leaves no staged prefix durable.
// ================================================================================================

#[test]
fn staged_prefix_rolls_back_when_the_logical_write_limit_is_crossed() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("staged-prefix-rollback").unwrap(),
    );
    // An ordinary backend (no injected I/O failure) with a deliberately tight mutation cap: the
    // first of two pairings' own `create_edge` call must succeed and stage a relationship in the
    // (uncommitted) `WriteTxn`'s overlay; the second pairing's own call must cross the cap.
    // Calibrated empirically against this exact fixture's own real cost (confirmed via a temporary
    // scratch scan, added, run, and removed -- not part of the committed diff): after removal of
    // the redundant IN_PAIR and NODE_TOTAL_DEGREE writes, one `:R` edge with no properties between
    // two already-`Reused` `:Person` nodes costs 7 mutations (charged as one block per
    // `create_edge` call, not incrementally per storage table write); two such edges cost 14
    // cumulative. 10 sits in the middle of that window -- above 7 (the first edge stages) and below
    // 14 (the second edge's own call crosses it).
    let limits = WriteLimits {
        max_write_mutations: 10,
        ..WriteLimits::default()
    };

    // Self-contained proof that 10 genuinely admits exactly one such edge (not zero) -- a separate,
    // isolated database under the identical limits, with a 1x1 product, must succeed. Without this,
    // "at least one relationship is staged" would rest only on an external, not-independently-
    // checked calibration.
    {
        let calib_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("staged-prefix-calibration").unwrap(),
        );
        let calib_owned = OwnedTemporaryDatabase::create(&calib_authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let calib_db = calib_owned.handle();
        schema(calib_db);
        seed_persons_tagged(calib_db, 1, &[10]);
        seed_persons_tagged(calib_db, 2, &[20]);
        run_write_and_commit(
            calib_db,
            "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)",
        )
        .expect(
            "calibration: a single edge must fit within max_write_mutations=10, proving the real \
             test below fails on the *second* pairing, not the first",
        );
        // A merely-successful `Result` here would also be produced by a no-op/zero-row statement,
        // so it alone would not prove one edge actually staged and committed. Check the exact
        // (single) committed record instead.
        assert_eq!(
            calib_db.edge_count().unwrap(),
            1,
            "the calibration statement must stage and commit exactly one edge"
        );
        assert_full_edge_records(calib_db, 1, 2, &[(10, 20)], &[]);
        calib_owned.close().unwrap();
    }

    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap();
    let db = owned.handle();
    schema(db);
    seed_persons_tagged(db, 1, &[10]);
    seed_persons_tagged(db, 2, &[20, 21]);

    let driving_ids = node_ids(db, 1);
    let applied_ids = node_ids(db, 2);
    assert_eq!(
        driving_ids.len(),
        1,
        "one driving-side person must be seeded"
    );
    assert_eq!(
        applied_ids.len(),
        2,
        "two applied-side persons must be seeded"
    );
    let (person_label, base_label_card) = {
        let cat = db.catalog().unwrap();
        let person_label = cat
            .label_id("Person")
            .unwrap()
            .expect("Person is pre-interned by schema()");
        let base_label_card = db.label_cardinality(person_label).unwrap();
        (person_label, base_label_card)
    };

    let base_seq = db.commit_seq().unwrap();
    let base_nodes = db.node_count().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    let before = governor_snapshot(&gov);
    let before_wakes = db.post_commit_wake_count();

    let err = run_write_and_commit_with(
        db,
        "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)",
        &gov,
    )
    .expect_err("the second pairing's own mutation must cross the configured cap");
    assert!(
        matches!(
            err,
            ExecError::Traverse(grax_traverse::TraverseError::WriteTooLarge(_))
        ),
        "expected WriteTooLarge, got {err:?}"
    );

    assert_eq!(
        db.commit_seq().unwrap(),
        base_seq,
        "the unconditional rollback arm must never advance commit_seq"
    );
    assert_eq!(
        db.node_count().unwrap(),
        base_nodes,
        "no dangling node effect from the staged-then-rolled-back prefix"
    );
    assert_eq!(
        db.label_cardinality(person_label).unwrap(),
        base_label_card,
        "no dangling label-statistics (STAT_LABEL_COUNT) drift from the staged-then-rolled-back prefix"
    );
    assert_no_wake_or_leaked_writer(db, before_wakes);
    assert_governor_restored(&gov, before, "staged-prefix rollback");
    assert_no_r_relationship_exists(db, &driving_ids, &applied_ids);

    // The division's own text: "a pre-close read alone is insufficient" -- the full no-effect
    // oracle (both `MATCH` adjacency directions, `reltype_count`, and a direct
    // `TopologyReadProduct::pair`
    // check) must be re-run after a full close/reopen, not just the coarse `commit_seq`/`edge_count`
    // pair. Reusing the exact `driving_ids`/`applied_ids` captured before the failed attempt (rather
    // than re-deriving them here) directly proves those specific node ids -- not merely "some" node
    // set of the right size -- survived the close/reopen.
    drop(owned);
    let reopened = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened_db = reopened.handle();
    assert_eq!(reopened_db.commit_seq().unwrap(), base_seq);
    assert_eq!(
        reopened_db.node_count().unwrap(),
        base_nodes,
        "no dangling node effect survives reopen"
    );
    assert_eq!(
        reopened_db.label_cardinality(person_label).unwrap(),
        base_label_card,
        "no dangling label-statistics (STAT_LABEL_COUNT) drift survives reopen"
    );
    assert_eq!(
        reopened_db.edge_count().unwrap(),
        0,
        "no staged-prefix relationship may survive reopen"
    );
    assert_eq!(
        node_ids(reopened_db, 1),
        driving_ids,
        "the exact driving-side node id set survives reopen"
    );
    assert_eq!(
        node_ids(reopened_db, 2),
        applied_ids,
        "the exact applied-side node id set survives reopen"
    );
    assert_no_r_relationship_exists(reopened_db, &driving_ids, &applied_ids);
    reopened.close().unwrap();
}

// ================================================================================================
// Leg 3 (the reason-(b) fixture's own centerpiece): a durable redb commit failure leaves none of
// its relationship set durable, and cleans up the poisoned handle without leaking anything.
// ================================================================================================

#[test]
fn durable_commit_failure_leaves_no_relationship_set_and_cleans_up_the_poisoned_handle() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("durable-commit-failure").unwrap(),
    );
    let (owned, plan) = open_backend(&authority);
    let db = owned.handle();
    schema(db);
    seed_persons_tagged(db, 1, &[10, 11, 12]);
    seed_persons_tagged(db, 2, &[20, 21]);

    let driving_ids = node_ids(db, 1);
    let applied_ids = node_ids(db, 2);
    assert_eq!(
        driving_ids.len(),
        3,
        "three driving-side persons must be seeded"
    );
    assert_eq!(
        applied_ids.len(),
        2,
        "two applied-side persons must be seeded"
    );
    // Captured *before* arming the plan: `Database::catalog()` unconditionally opens a fresh snapshot
    // product, and on redb the fault plan's own one-shot self-clearing after the doomed commit fires
    // does not "unpoison" the handle -- so `rel_type_id` must not be looked up via `db.catalog()`
    // again after the failure, only before it (mirrors why `driving_ids`/`applied_ids` above are
    // captured up front rather than re-derived post-failure).
    let (person_label, base_label_card, rel_type_id) = {
        let cat = db.catalog().unwrap();
        let person_label = cat
            .label_id("Person")
            .unwrap()
            .expect("Person is pre-interned by schema()");
        let rel_type_id = cat
            .reltype_id("R")
            .unwrap()
            .expect("R is pre-interned by schema()");
        let base_label_card = db.label_cardinality(person_label).unwrap();
        (person_label, base_label_card, rel_type_id)
    };

    let base_seq = db.commit_seq().unwrap();
    let base_nodes = db.node_count().unwrap();
    let before_wakes = db.post_commit_wake_count();
    let gov = MemoryGovernor::new(1 << 20);
    let before_gov = governor_snapshot(&gov);

    // Deliberately introduces one propkey ("weight") never pre-interned by `schema()`, so a failed
    // durable commit's own dictionary effects are genuinely exercised, not vacuously satisfied by
    // reusing only already-interned catalog entries -- mirrors `phase5_statement.rs`'s own leg C7,
    // which uses a fresh label in its own failing CREATE for the identical reason.
    //
    // Captures every staged edge (via `run_write_and_commit_with_capture`'s own mapper, which runs
    // "after a successful drive and before commit") into `staged`, through interior mutability --
    // `execute_write_and_commit_with`'s mapped return value would otherwise be silently discarded on
    // the `Err` path this leg deliberately takes. Without this, `ExecError::Storage(Io(_))` alone
    // would not distinguish a genuine "all six relationships staged, then the commit itself failed"
    // outcome from a silently-broken zero-row bridge: an empty write still calls the armed backend's
    // own `write` at commit time (the bare commit-seq bump alone touches the file), so the same error
    // would surface either way.
    let staged: RefCell<Vec<StagedEdge>> = RefCell::new(Vec::new());
    // The mapper's own `cat: &dyn Catalog` parameter is the write's own in-progress dictionary view,
    // which already sees "weight" (interned during this same, not-yet-committed write) -- unlike
    // `db.catalog()` called after the fact, which only ever sees durably-committed state and would
    // never see an interning that a failed commit discarded.
    let weight_id: RefCell<Option<grax_core::PropKeyId>> = RefCell::new(None);
    plan.arm_next_commit_failure();
    let err = run_write_and_commit_with_capture(
        db,
        "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[r:R {weight: 7}]->(b) \
         RETURN r, a, b, a.tag, b.tag",
        &gov,
        |rs, cat| {
            use grax_core::{ResultCell, Value};
            *weight_id.borrow_mut() = cat.propkey_id("weight").unwrap();
            for row in &rs.rows {
                let edge = match &row[0] {
                    ResultCell::Edge(e) => e.clone(),
                    other => panic!("expected an Edge, got {other:?}"),
                };
                let a = match &row[1] {
                    ResultCell::Node(n) => n.id,
                    other => panic!("expected a Node, got {other:?}"),
                };
                let b = match &row[2] {
                    ResultCell::Node(n) => n.id,
                    other => panic!("expected a Node, got {other:?}"),
                };
                let a_tag = match &row[3] {
                    ResultCell::Value(Value::Int(v)) => *v,
                    other => panic!("expected Int, got {other:?}"),
                };
                let b_tag = match &row[4] {
                    ResultCell::Value(Value::Int(v)) => *v,
                    other => panic!("expected Int, got {other:?}"),
                };
                staged.borrow_mut().push((edge, a, b, a_tag, b_tag));
            }
        },
    )
    .expect_err("the durable commit must fail");

    assert!(
        matches!(err, ExecError::Storage(StorageError::Io(_))),
        "expected the delegated stable-storage Io code (the commit boundary surfaces a raw \
         StorageError directly as ExecError::Storage, not wrapped through TraverseError -- the \
         commit happens in execute_write_and_commit's own wrapper, after the traversal/execution \
         phase completes), got {err:?}"
    );

    // Prove the full composed 3x2=6 set was genuinely staged, with correct type/endpoints/property,
    // before the commit attempt was even made.
    let staged = staged.into_inner();
    assert_eq!(
        staged.len(),
        6,
        "all six relationships (3x2) must be staged before the doomed commit attempt"
    );
    let weight_id = weight_id
        .into_inner()
        .expect("weight must have been interned in the write's own overlay dictionary");
    let expect_propmap: BTreeMap<grax_core::PropKeyId, grax_core::Value> =
        BTreeMap::from([(weight_id, grax_core::Value::Int(7))]);
    let mut staged_ids = BTreeSet::new();
    let mut staged_pairs: Vec<(i64, i64)> = Vec::new();
    for (edge, a_id, b_id, a_tag, b_tag) in &staged {
        assert!(
            staged_ids.insert(edge.id),
            "duplicate staged edge id {:?}",
            edge.id
        );
        assert_edge_record_matches(edge, *a_id, *b_id, rel_type_id, &expect_propmap);
        assert!(
            driving_ids.contains(a_id),
            "staged src {a_id:?} must be one of the seeded driving-side node ids"
        );
        assert!(
            applied_ids.contains(b_id),
            "staged dst {b_id:?} must be one of the seeded applied-side node ids"
        );
        staged_pairs.push((*a_tag, *b_tag));
    }
    staged_pairs.sort_unstable();
    assert_eq!(
        staged_pairs,
        reference_cross_product(&[10, 11, 12], &[20, 21]),
        "exact staged (driving_tag, applied_tag) multiset, before the commit ever ran"
    );

    // The first and last of these touch no storage, so they hold on a poisoned handle too.
    assert_no_wake_or_leaked_writer(db, before_wakes);
    let durable_seq = assert_write_lane_after_failed_commit(db, base_seq, base_nodes);
    assert_governor_restored(&gov, before_gov, "durable commit failure");

    drop(owned);
    let reopened = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened_db = reopened.handle();
    assert_eq!(
        reopened_db.commit_seq().unwrap(),
        durable_seq,
        "the failed commit advanced no durable commit_seq"
    );
    assert_eq!(
        reopened_db.node_count().unwrap(),
        base_nodes,
        "no dangling node effect survives reopen"
    );
    assert_eq!(
        reopened_db.label_cardinality(person_label).unwrap(),
        base_label_card,
        "no dangling label-statistics (STAT_LABEL_COUNT) drift survives reopen"
    );
    assert_eq!(
        reopened_db.edge_count().unwrap(),
        0,
        "no edge from the failed commit's attempted set survives reopen"
    );
    assert_eq!(
        node_ids(reopened_db, 1),
        driving_ids,
        "the exact driving-side node id set survives reopen"
    );
    assert_eq!(
        node_ids(reopened_db, 2),
        applied_ids,
        "the exact applied-side node id set survives reopen"
    );
    assert_no_r_relationship_exists(reopened_db, &driving_ids, &applied_ids);
    {
        let cat = reopened_db.catalog().unwrap();
        assert!(
            cat.propkey_id("weight").unwrap().is_none(),
            "the failed commit must not durably intern the edge property's fresh propkey"
        );
    }
    reopened.close().unwrap();
}

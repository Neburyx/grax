//! Database construction and the bulk loader, shared by the `grax-load` binary and the end-to-end
//! test. Deliberately library code rather than binary-private code: a second copy of the loader
//! would let the tested load path drift away from the benchmarked one.

use crate::{edge_dst, edge_weight, node_age, node_country, node_name, Spec};
use grax::{Database, IndexState, LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use std::time::{Duration, Instant};

/// A no-op post-commit effects consumer, behaviourally identical to the `NoopEffectsSink` that
/// `Database::create`/`create_with_limits` install by default (that type is not re-exported past
/// `grax-storage`'s boundary, so the harness declares its own rather than widening a public API for
/// a benchmark's convenience).
pub struct Discard;
impl grax_storage::EffectsSink for Discard {
    fn consume(&self, _effects: grax_storage::CommitEffects) {}
}

/// The engine memory budget for one run: the governor ceiling and selected store cache, both explicit.
#[derive(Clone, Copy, Debug)]
pub struct Budget {
    pub ceiling_mib: usize,
    pub cache_mib: usize,
}

impl Budget {
    fn memory(&self) -> grax_storage::MemoryConfig {
        grax_storage::MemoryConfig {
            total_ceiling: self.ceiling_mib << 20,
            store_cache: self.cache_mib << 20,
            write_buffer_percent: grax_storage::MemoryConfig::DEFAULT_WRITE_BUFFER_PERCENT,
            thresholds: grax_storage::PressureThresholds::default(),
        }
    }
}

/// Write caps for a load. Each created edge charges eight mutations against
/// `max_write_mutations` (metadata, record, three adjacency/counter families), so the shipped 1M
/// default caps one commit at 125k ordinary edges; the bulk loader may raise the cap for larger
/// durable batches. This is a configuration knob, not an engine limit.
pub fn load_limits(max_mutations: u64, max_write_mib: u64) -> grax_storage::WriteLimits {
    grax_storage::WriteLimits {
        max_write_mutations: max_mutations,
        max_write_bytes: max_write_mib * 1024 * 1024,
        ..grax_storage::WriteLimits::default()
    }
}

/// Create a fresh database at an explicit budget. Uses the `#[doc(hidden)]`
/// `Database::from_storage_for_test` seam because it is the only public route to a custom
/// `MemoryConfig` through the facade; the handle is otherwise assembled exactly as
/// `Database::create_with_limits` would assemble it.
pub fn create_db(path: &str, budget: Budget, limits: grax_storage::WriteLimits) -> Database {
    let storage = grax_storage::Database::create_with_config(
        path,
        limits,
        budget.memory(),
        Box::new(Discard),
    )
    .expect("create storage");
    Database::from_storage_for_test(storage).expect("assemble facade")
}

/// Open an existing database at an explicit budget.
pub fn open_db(path: &str, budget: Budget) -> Database {
    let storage = grax_storage::Database::open_with_config(
        path,
        grax_storage::WriteLimits::default(),
        budget.memory(),
        Box::new(Discard),
    )
    .expect("open storage");
    Database::from_storage_for_test(storage).expect("assemble facade")
}

/// The interned ids the dataset uses.
pub struct Dict {
    pub person: LabelId,
    pub knows: RelTypeId,
    pub key: PropKeyId,
    pub name: PropKeyId,
    pub age: PropKeyId,
    pub country: PropKeyId,
    pub weight: PropKeyId,
}

/// Intern every label/type/property key the dataset needs, in one commit.
pub fn intern(db: &Database) -> Dict {
    let w = db.storage().begin_write().expect("begin write");
    let d = Dict {
        person: w.intern_label("Person").unwrap(),
        knows: w.intern_reltype("KNOWS").unwrap(),
        key: w.intern_propkey("key").unwrap(),
        name: w.intern_propkey("name").unwrap(),
        age: w.intern_propkey("age").unwrap(),
        country: w.intern_propkey("country").unwrap(),
        weight: w.intern_propkey("weight").unwrap(),
    };
    w.commit().unwrap();
    d
}

/// Load nodes with one single-row `CREATE` statement per node, `batch` statements per explicit
/// transaction — the STATEMENT-PARITY node path, the exact shape a Bolt client uses when it issues
/// individual `CREATE`s inside one explicit transaction. Goes through the full query language:
/// lex, parse, bind, plan, execute, per statement.
pub fn load_nodes_stmt(db: &Database, spec: &Spec, batch: u64, progress: bool) -> f64 {
    use grax::params;
    let t = Instant::now();
    let mut i = 0;
    while i < spec.nodes {
        let end = (i + batch).min(spec.nodes);
        let mut tx = db.begin_write().expect("begin write txn");
        for k in i..end {
            let stmt = format!(
                "CREATE (:Person {{key: {}, name: '{}', age: {}, country: '{}'}})",
                k,
                node_name(k),
                node_age(spec.seed, k),
                node_country(spec.seed, k)
            );
            tx.run(&stmt, params! {}).expect("create node stmt");
        }
        tx.commit().expect("commit");
        i = end;
        if progress && i % (batch * 20) == 0 {
            eprintln!(
                "stmt-nodes {i}/{} {:.0}/s",
                spec.nodes,
                i as f64 / t.elapsed().as_secs_f64()
            );
        }
    }
    t.elapsed().as_secs_f64()
}

/// Load nodes with one `ingest` call per transaction carrying `batch` nodes — the TRANSACTION-PARITY
/// node path, the counterpart of Neo4j's `UNWIND $rows AS r CREATE (...)`: one client call, one
/// transaction, `batch` elements.
pub fn load_nodes_batch(
    db: &Database,
    d: &Dict,
    spec: &Spec,
    batch: u64,
    progress: bool,
) -> (f64, Vec<NodeId>) {
    let mut ids: Vec<NodeId> = Vec::with_capacity(spec.nodes as usize);
    let t = Instant::now();
    let mut i = 0;
    while i < spec.nodes {
        let end = (i + batch).min(spec.nodes);
        let w = db.storage().begin_write().expect("begin write");
        w.ingest(|b| {
            for k in i..end {
                let mut p = PropMap::new();
                p.insert(d.key, Value::Int(k as i64));
                p.insert(d.name, Value::Str(node_name(k)));
                p.insert(d.age, Value::Int(node_age(spec.seed, k)));
                p.insert(
                    d.country,
                    Value::Str(node_country(spec.seed, k).to_string()),
                );
                ids.push(b.create_node(vec![d.person], p)?);
            }
            Ok(())
        })
        .expect("ingest nodes");
        w.commit().expect("commit nodes");
        i = end;
        if progress && i % (batch * 10) == 0 {
            eprintln!(
                "batch-nodes {i}/{} {:.0}/s",
                spec.nodes,
                i as f64 / t.elapsed().as_secs_f64()
            );
        }
    }
    (t.elapsed().as_secs_f64(), ids)
}

/// Recover the `key -> NodeId` mapping by reading it back, for a run whose node phase did not return
/// ids (the statement path creates nodes through the query language and never sees a `NodeId`).
/// Uses the property index, so this is a seek per key rather than a scan.
pub fn node_ids_by_key(db: &Database, spec: &Spec) -> Vec<NodeId> {
    use grax::params;
    let mut ids = Vec::with_capacity(spec.nodes as usize);
    for k in 0..spec.nodes {
        let rs = db
            .session()
            .run(
                &format!("MATCH (n:Person {{key: {k}}}) RETURN n"),
                params! {},
            )
            .expect("lookup node by key");
        assert_eq!(rs.rows.len(), 1, "exactly one node should hold key {k}");
        match &rs.rows[0][0] {
            grax::ResultCell::Node(n) => ids.push(n.id),
            other => panic!("expected a node projection, got {other:?}"),
        }
    }
    ids
}

/// Which order a batch's edges are applied in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeOrder {
    /// `(src=k, j)` iteration order — the shared-spec order `lib.rs`'s own doc comment promises
    /// ("the Grax loader are provably driven by ONE spec... in the same order" as the Neo4j CSV
    /// writer). The baseline; every pre-existing call site keeps this.
    AsWritten,
    /// Materializes one window's whole `(k, j, dst NodeId)` set first, sorts it by
    /// `(dst.get(), k, j)`, then applies `create_edge` in that order — an experiment in adjacency
    /// locality, not a drop-in replacement for
    /// `AsWritten`: `EdgeId`s allocate immediately before each edge record is inserted
    /// (`crates/grax-storage/src/db.rs`), so this changes `EdgeId` allocation order and therefore
    /// the resulting database's physical adjacency layout relative to `AsWritten`. A separately
    /// labeled load shape, never the default — opt in via `--edge-order sorted-by-dst`.
    SortedByDst,
}

impl EdgeOrder {
    /// The `grax-load.rs` report's `edge_order` field / `--edge-order` flag's own spelling.
    pub fn as_report_str(self) -> &'static str {
        match self {
            EdgeOrder::AsWritten => "as_written",
            EdgeOrder::SortedByDst => "sorted_by_dst",
        }
    }
}

/// Apply one window's edges (`range` of `k`) through one `w.ingest` call, in `order`. Shared by
/// [`load_edges_batch`] and [`load_bulk`]'s edge phase so the two loops cannot drift apart.
fn apply_edge_window(
    w: &grax_storage::WriteTxn<'_>,
    d: &Dict,
    spec: &Spec,
    ids: &[NodeId],
    range: std::ops::Range<u64>,
    order: EdgeOrder,
) {
    match order {
        EdgeOrder::AsWritten => {
            w.ingest(|b| {
                for k in range.clone() {
                    for j in 0..spec.edges_per_node {
                        let dst = edge_dst(spec, k, j);
                        let mut p = PropMap::new();
                        p.insert(d.weight, Value::Int(edge_weight(spec.seed, k, j)));
                        b.create_edge(ids[k as usize], ids[dst as usize], d.knows, p)?;
                    }
                }
                Ok(())
            })
            .expect("ingest edges");
        }
        EdgeOrder::SortedByDst => {
            // The complete `(k, j, resolved dst NodeId, weight)` record is materialized BEFORE
            // sorting -- `weight` is computed once here, carried through the sort, and used
            // as-is when applying, never recomputed afterward from a (k, j) that survived the
            // sort only by position.
            let mut rows: Vec<(u64, u64, NodeId, i64)> = Vec::with_capacity(
                (range.end - range.start) as usize * spec.edges_per_node as usize,
            );
            for k in range.clone() {
                for j in 0..spec.edges_per_node {
                    let dst = edge_dst(spec, k, j);
                    let weight = edge_weight(spec.seed, k, j);
                    rows.push((k, j, ids[dst as usize], weight));
                }
            }
            rows.sort_by_key(|(k, j, dst_id, _)| (dst_id.get(), *k, *j));
            w.ingest(|b| {
                for (k, _, dst_id, weight) in &rows {
                    let mut p = PropMap::new();
                    p.insert(d.weight, Value::Int(*weight));
                    b.create_edge(ids[*k as usize], *dst_id, d.knows, p)?;
                }
                Ok(())
            })
            .expect("ingest edges");
        }
    }
}

/// Load edges with one `ingest` call per transaction carrying `batch` edges and resolved existing
/// node IDs. This loader path is tracked by `cap.legacy.load.internal_id_edges`; query-language
/// relationship creation is tracked independently by the capability registry and its cited probes.
pub fn load_edges_batch(
    db: &Database,
    d: &Dict,
    spec: &Spec,
    ids: &[NodeId],
    batch: u64,
    progress: bool,
    order: EdgeOrder,
) -> f64 {
    let span = (batch / spec.edges_per_node).max(1);
    let t = Instant::now();
    let mut i = 0;
    while i < spec.nodes {
        let end = (i + span).min(spec.nodes);
        let w = db.storage().begin_write().expect("begin write");
        apply_edge_window(&w, d, spec, ids, i..end, order);
        w.commit().expect("commit edges");
        i = end;
        if progress && i % (span * 10) == 0 {
            eprintln!(
                "batch-edges {}/{} {:.0}/s",
                i * spec.edges_per_node,
                spec.edges(),
                (i * spec.edges_per_node) as f64 / t.elapsed().as_secs_f64()
            );
        }
    }
    t.elapsed().as_secs_f64()
}

/// Per-phase load timings.
#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct LoadTimings {
    pub node_secs: f64,
    pub edge_secs: f64,
}

/// The bulk path: batched `WriteTxn::ingest` commits, the fastest ingest Grax exposes. Every batch is
/// still one durable `Immediate`-fsync commit.
///
/// Node ids are captured in key order so the edge phase can translate a generated key into the real
/// `NodeId` the engine assigned — the loader never assumes ids are contiguous with keys.
pub fn load_bulk(
    db: &Database,
    d: &Dict,
    spec: &Spec,
    node_batch: u64,
    edge_batch: u64,
    progress: bool,
    order: EdgeOrder,
) -> LoadTimings {
    let mut ids: Vec<NodeId> = Vec::with_capacity(spec.nodes as usize);
    let t = Instant::now();
    let mut i = 0;
    while i < spec.nodes {
        let end = (i + node_batch).min(spec.nodes);
        let w = db.storage().begin_write().expect("begin write");
        w.ingest(|b| {
            for k in i..end {
                let mut p = PropMap::new();
                p.insert(d.key, Value::Int(k as i64));
                p.insert(d.name, Value::Str(node_name(k)));
                p.insert(d.age, Value::Int(node_age(spec.seed, k)));
                p.insert(
                    d.country,
                    Value::Str(node_country(spec.seed, k).to_string()),
                );
                ids.push(b.create_node(vec![d.person], p)?);
            }
            Ok(())
        })
        .expect("ingest nodes");
        w.commit().expect("commit nodes");
        i = end;
        if progress && i % (node_batch * 10) == 0 {
            eprintln!(
                "nodes {i}/{} {:.0}/s",
                spec.nodes,
                i as f64 / t.elapsed().as_secs_f64()
            );
        }
    }
    let node_secs = t.elapsed().as_secs_f64();

    let span = (edge_batch / spec.edges_per_node).max(1);
    let t = Instant::now();
    let mut i = 0;
    while i < spec.nodes {
        let end = (i + span).min(spec.nodes);
        let w = db.storage().begin_write().expect("begin write");
        apply_edge_window(&w, d, spec, &ids, i..end, order);
        w.commit().expect("commit edges");
        i = end;
        if progress && i % (span * 10) == 0 {
            eprintln!(
                "edges {}/{} {:.0}/s",
                i * spec.edges_per_node,
                spec.edges(),
                (i * spec.edges_per_node) as f64 / t.elapsed().as_secs_f64()
            );
        }
    }
    LoadTimings {
        node_secs,
        edge_secs: t.elapsed().as_secs_f64(),
    }
}

/// Register the `(Person, key)` property index and wait until the asynchronous DDL job reports
/// `Online`. Returns the elapsed build time. `CREATE INDEX` returns as soon as the job is
/// registered, exactly like Neo4j's, so timing only the registration would flatter both engines.
pub fn build_index(db: &Database, d: &Dict) -> f64 {
    let t = Instant::now();
    db.create_index(d.person, d.key).expect("create index");
    loop {
        let views = db.indexes().expect("list indexes");
        if views
            .value()
            .iter()
            .any(|v| matches!(v.state, IndexState::Online))
        {
            break;
        }
        assert!(
            !views
                .value()
                .iter()
                .any(|v| matches!(v.state, IndexState::Failed)),
            "index build failed"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    t.elapsed().as_secs_f64()
}

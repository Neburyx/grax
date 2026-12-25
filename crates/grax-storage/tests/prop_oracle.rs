//! Generalized property/state-machine oracle (phase-1, `phase1_prop::ops_match_oracle`; extended for
//! P3's `phase3_prop::index_matches_oracle`). Random CRUD **and index DDL** sequences are applied to
//! **both** a real [`Database`] and the obviously-correct `grax_testkit::oracle::ModelGraph`; after
//! **every committed op** the two are asserted equivalent — not just by record counts but **through
//! the real `Topology`** (`neighbors`, `edges_between`, `degree`, all directions ± type filter),
//! exact stats, `commit_seq`, **and now a property-index seek against a brute-force filter over the
//! oracle** (P3 scope item 7/`phase3_prop::index_matches_oracle`).
//!
//! Design notes:
//! - **Op alphabet completeness**: create/delete node, `detach_delete`, create/delete edge, add/
//!   remove label, set/remove node & edge prop, `SET p = null` exercised as `≡ REMOVE p` (ADR-069),
//!   and now `CREATE INDEX`/`DROP INDEX`/one backfill-or-cleanup segment on a fixed `(label, prop)`
//!   pair (`TARGET_LABEL`/`TARGET_PROP`, both already inside the existing small `LABELS`/`KEYS`
//!   domains, so ordinary CRUD ops already touch it some of the time without any special-casing).
//!   The model and engine must agree these are the same observable transition.
//! - **Id remapping**: generated ops reference the *k-th live* node/edge (an index into the current
//!   live set, taken mod its length), remapped at execution to the writer-allocated id. Because the
//!   engine and model share the engine's allocated ids, both stay in lockstep and a reference can
//!   never land on a just-deleted entity (a defined, non-spurious outcome).
//! - **Sparse id space + fixtures**: interleaved create/delete makes ids sparse; small
//!   label/type/key domains force self-loops, multi-edges, and shared labels — where adjacency /
//!   degree / dedup bugs hide.
//! - `max_degree_upper_bound` is asserted as an **upper bound** (`>=` actual), never equality
//!   (stale-high after deletes by design). Exact stats compare byte-for-byte; `commit_seq` equals
//!   the committed-write count (logical no-ops still commit and advance it) — `apply_op` now returns
//!   the **count** of commits an op produced (0, 1, or — for the multi-job DDL-tick op — more), not
//!   just a bool, since one `RunIndexSegment` op can drive several due jobs' segments in one call.
//! - **Index parity is checked whenever the target generation is `Online`** (a `Building`
//!   generation is never seek-offered at all, ADR-060 — its own maintenance correctness is already
//!   covered by slice 4/6c's dedicated tests); a single small `batch_size` (1) for driven segments
//!   maximizes how often a genuinely `Building` generation is observed across a run, rather than
//!   backfill always completing in one step.
#![cfg(unix)]

use grax_core::cmp::group_eq;
use grax_core::{Direction, EdgeId, LabelId, NodeId, PropKeyId, RelTypeId, Value};
use grax_index::{prop_seek, IndexKey, Predicate};
use grax_storage::{Database, SegmentOutcome, StorageError};
use grax_testkit::oracle::{EntityRef, ModelGraph, Op};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{StoreProductTopology, Topology};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

// Small domains so labels/types/keys collide (multi-edges of one type, shared labels, etc.).
const LABELS: u32 = 3;
const TYPES: u32 = 3;
const KEYS: u32 = 3;

/// The one `(label, prop)` pair `CreateIndex`/`DropIndex`/`RunIndexSegment` target — inside the
/// existing small domains above, so ordinary `AddLabel`/`SetNodeProp` ops already touch it some of
/// the time with no generator special-casing.
const TARGET_LABEL: u32 = 0;
const TARGET_PROP: u32 = 0;
/// Deliberately tiny: maximizes how often a multi-op run observes a genuinely `Building`
/// generation (vs. backfill always completing in a single `RunIndexSegment` op).
const INDEX_SEGMENT_BATCH: u64 = 1;

/// A generated op referencing live entities by index (resolved mod the live-set length at exec).
#[derive(Clone, Debug)]
enum AbsOp {
    AddNode {
        labels: Vec<u32>,
    },
    AddEdge {
        src: usize,
        dst: usize,
        ty: u32,
    },
    DeleteNode {
        node: usize,
    },
    DetachDelete {
        node: usize,
    },
    DeleteEdge {
        edge: usize,
    },
    AddLabel {
        node: usize,
        label: u32,
    },
    RemoveLabel {
        node: usize,
        label: u32,
    },
    SetNodeProp {
        node: usize,
        key: u32,
        value: Value,
    },
    RemoveNodeProp {
        node: usize,
        key: u32,
    },
    SetNodePropNull {
        node: usize,
        key: u32,
    },
    SetEdgeProp {
        edge: usize,
        key: u32,
        value: Value,
    },
    RemoveEdgeProp {
        edge: usize,
        key: u32,
    },
    /// `CREATE INDEX` on `(TARGET_LABEL, TARGET_PROP)`. A no-op (no commit) if one is already
    /// `Building`/`Online` — `IndexAlreadyExists` is an expected, benign outcome here, not a
    /// failure, since the state machine may draw this op while one is already in flight.
    CreateIndex,
    /// `DROP INDEX` on the same pair. A no-op if none is currently registered.
    DropIndex,
    /// One scheduler "tick" without a background thread (slice 6d's own primitives, driven by
    /// hand): reclaim any bare `Failed` generation, then run one bounded segment for every
    /// currently `Building`/`Dropping` job. Each `run_index_job_segment`/`reclaim_failed_generations`
    /// call is its own commit, so this op can advance `commit_seq` by more than one.
    RunIndexSegment,
}

fn arb_value() -> impl Strategy<Value = Value> {
    prop_oneof![
        (0i64..4).prop_map(Value::Int),
        // Shares the same small domain as `Value::Int` above so `1`/`1.0`-style unification
        // collisions happen often, exercising `OrderKey`'s unified numeric domain in the index
        // parity check below, not just distinct never-colliding values.
        (0i64..4).prop_map(|n| Value::Float(n as f64)),
        any::<bool>().prop_map(Value::Bool),
        prop_oneof![Just("x"), Just("yy"), Just("")].prop_map(|s| Value::Str(s.into())),
    ]
}

fn arb_op() -> impl Strategy<Value = AbsOp> {
    let idx = 0usize..10_000;
    prop_oneof![
        // weight creation heavily so the graph actually grows
        4 => proptest::collection::vec(0u32..LABELS, 0..3).prop_map(|labels| AbsOp::AddNode { labels }),
        4 => (idx.clone(), idx.clone(), 0u32..TYPES)
            .prop_map(|(src, dst, ty)| AbsOp::AddEdge { src, dst, ty }),
        1 => idx.clone().prop_map(|node| AbsOp::DeleteNode { node }),
        2 => idx.clone().prop_map(|node| AbsOp::DetachDelete { node }),
        2 => idx.clone().prop_map(|edge| AbsOp::DeleteEdge { edge }),
        2 => (idx.clone(), 0u32..LABELS).prop_map(|(node, label)| AbsOp::AddLabel { node, label }),
        1 => (idx.clone(), 0u32..LABELS).prop_map(|(node, label)| AbsOp::RemoveLabel { node, label }),
        2 => (idx.clone(), 0u32..KEYS, arb_value())
            .prop_map(|(node, key, value)| AbsOp::SetNodeProp { node, key, value }),
        1 => (idx.clone(), 0u32..KEYS).prop_map(|(node, key)| AbsOp::RemoveNodeProp { node, key }),
        1 => (idx.clone(), 0u32..KEYS).prop_map(|(node, key)| AbsOp::SetNodePropNull { node, key }),
        2 => (idx.clone(), 0u32..KEYS, arb_value())
            .prop_map(|(edge, key, value)| AbsOp::SetEdgeProp { edge, key, value }),
        1 => (idx.clone(), 0u32..KEYS).prop_map(|(edge, key)| AbsOp::RemoveEdgeProp { edge, key }),
        3 => Just(AbsOp::CreateIndex),
        2 => Just(AbsOp::DropIndex),
        4 => Just(AbsOp::RunIndexSegment),
    ]
}

fn se<T>(r: Result<T, StorageError>) -> Result<T, TestCaseError> {
    r.map_err(|e| TestCaseError::fail(format!("storage error: {e}")))
}

fn te<T>(r: Result<T, grax_topology::TopologyError>) -> Result<T, TestCaseError> {
    r.map_err(|e| TestCaseError::fail(format!("topology error: {e}")))
}

/// Apply one abstract op to both engine and model; return the number of durable commits it
/// produced (used to track the expected `commit_seq`). Every CRUD variant is 0 or 1; `None`-
/// returning branches are skipped no-ops. `RunIndexSegment` can be more than 1: it drives every
/// currently-due job's own segment call, each its own commit.
fn apply_op(
    db: &Database,
    model: &mut ModelGraph,
    live_nodes: &[u64],
    live_edges: &[u64],
    op: &AbsOp,
) -> Result<u64, TestCaseError> {
    let pick = |v: &[u64], i: usize| -> Option<u64> {
        if v.is_empty() {
            None
        } else {
            Some(v[i % v.len()])
        }
    };
    match op {
        AbsOp::AddNode { labels } => {
            let id = se(db.create_node(labels.iter().map(|&l| LabelId(l)).collect(), no_props()))?;
            model.apply(&Op::AddNode {
                id: id.get(),
                labels: labels.clone(),
            });
            Ok(1)
        }
        AbsOp::AddEdge { src, dst, ty } => {
            let (Some(s), Some(d)) = (pick(live_nodes, *src), pick(live_nodes, *dst)) else {
                return Ok(0);
            };
            let id = se(db.create_edge(NodeId(s), NodeId(d), RelTypeId(*ty), no_props()))?;
            model.apply(&Op::AddEdge {
                id: id.get(),
                src: s,
                dst: d,
                ty: *ty,
            });
            Ok(1)
        }
        AbsOp::DeleteNode { node } => {
            let Some(n) = pick(live_nodes, *node) else {
                return Ok(0);
            };
            let has_edges = model.edges.values().any(|e| e.src == n || e.dst == n);
            let res = db.delete_node(NodeId(n));
            if has_edges {
                // Plain delete of a node with incident edges must be rejected, state unchanged.
                prop_assert!(
                    matches!(res, Err(StorageError::NodeHasEdges(_))),
                    "delete_node on a node with edges must reject, got {res:?}"
                );
                Ok(0)
            } else {
                se(res)?;
                model.apply(&Op::DeleteNode { id: n });
                Ok(1)
            }
        }
        AbsOp::DetachDelete { node } => {
            let Some(n) = pick(live_nodes, *node) else {
                return Ok(0);
            };
            se(db.detach_delete(NodeId(n)))?;
            model.apply(&Op::DeleteNode { id: n }); // model DeleteNode is detach-style
            Ok(1)
        }
        AbsOp::DeleteEdge { edge } => {
            let Some(e) = pick(live_edges, *edge) else {
                return Ok(0);
            };
            se(db.delete_edge(EdgeId(e)))?;
            model.apply(&Op::DeleteEdge { id: e });
            Ok(1)
        }
        AbsOp::AddLabel { node, label } => {
            let Some(n) = pick(live_nodes, *node) else {
                return Ok(0);
            };
            se(db.add_label(NodeId(n), LabelId(*label)))?;
            model.apply(&Op::AddLabel {
                node: n,
                label: *label,
            });
            Ok(1)
        }
        AbsOp::RemoveLabel { node, label } => {
            let Some(n) = pick(live_nodes, *node) else {
                return Ok(0);
            };
            se(db.remove_label(NodeId(n), LabelId(*label)))?;
            model.apply(&Op::RemoveLabel {
                node: n,
                label: *label,
            });
            Ok(1)
        }
        AbsOp::SetNodeProp { node, key, value } => {
            let Some(n) = pick(live_nodes, *node) else {
                return Ok(0);
            };
            se(db.set_node_prop(NodeId(n), PropKeyId(*key), value.clone()))?;
            model.apply(&Op::SetProp {
                entity: EntityRef::Node(n),
                key: *key,
                value: value.clone(),
            });
            Ok(1)
        }
        AbsOp::SetNodePropNull { node, key } => {
            let Some(n) = pick(live_nodes, *node) else {
                return Ok(0);
            };
            // SET p = null  ≡  REMOVE p  (ADR-069): engine strips it, model removes it.
            se(db.set_node_prop(NodeId(n), PropKeyId(*key), Value::Null))?;
            model.apply(&Op::SetProp {
                entity: EntityRef::Node(n),
                key: *key,
                value: Value::Null,
            });
            Ok(1)
        }
        AbsOp::RemoveNodeProp { node, key } => {
            let Some(n) = pick(live_nodes, *node) else {
                return Ok(0);
            };
            se(db.remove_node_prop(NodeId(n), PropKeyId(*key)))?;
            model.apply(&Op::RemoveProp {
                entity: EntityRef::Node(n),
                key: *key,
            });
            Ok(1)
        }
        AbsOp::SetEdgeProp { edge, key, value } => {
            let Some(e) = pick(live_edges, *edge) else {
                return Ok(0);
            };
            se(db.set_edge_prop(EdgeId(e), PropKeyId(*key), value.clone()))?;
            model.apply(&Op::SetProp {
                entity: EntityRef::Edge(e),
                key: *key,
                value: value.clone(),
            });
            Ok(1)
        }
        AbsOp::RemoveEdgeProp { edge, key } => {
            let Some(e) = pick(live_edges, *edge) else {
                return Ok(0);
            };
            se(db.remove_edge_prop(EdgeId(e), PropKeyId(*key)))?;
            model.apply(&Op::RemoveProp {
                entity: EntityRef::Edge(e),
                key: *key,
            });
            Ok(1)
        }
        // DDL never touches `model` -- neither `CreateIndex`/`DropIndex`/`RunIndexSegment` has any
        // effect the oracle tracks; only `commit_seq` bookkeeping cares whether they committed.
        AbsOp::CreateIndex => {
            match db.create_index(LabelId(TARGET_LABEL), PropKeyId(TARGET_PROP)) {
                Ok(_) => Ok(1),
                Err(StorageError::IndexAlreadyExists { .. }) => Ok(0),
                Err(e) => se(Err(e)),
            }
        }
        AbsOp::DropIndex => match db.drop_index(LabelId(TARGET_LABEL), PropKeyId(TARGET_PROP)) {
            Ok(_) => Ok(1),
            Err(StorageError::IndexNotFound { .. }) => Ok(0),
            Err(e) => se(Err(e)),
        },
        AbsOp::RunIndexSegment => {
            let mut commits = 0u64;
            if !se(db.reclaim_failed_generations())?.is_empty() {
                commits += 1;
            }
            for job_id in se(db.due_index_jobs())? {
                let outcome = se(db.run_index_job_segment(job_id, INDEX_SEGMENT_BATCH))?;
                if outcome != SegmentOutcome::NoOp {
                    commits += 1;
                }
            }
            Ok(commits)
        }
    }
}

fn no_props() -> BTreeMap<PropKeyId, Value> {
    BTreeMap::new()
}

/// Debug-string structural comparison of a prop map (`Value` has no `PartialEq` by design; the
/// closed value set here — Int/Bool/Str — has deterministic, structural `Debug`).
fn props_repr(map: &BTreeMap<u32, Value>) -> String {
    format!("{map:?}")
}

fn engine_props(map: &BTreeMap<PropKeyId, Value>) -> BTreeMap<u32, Value> {
    map.iter().map(|(k, v)| (k.get(), v.clone())).collect()
}

fn collect_neighbors(
    topo: &impl Topology,
    n: u64,
    dir: Direction,
    ty: Option<RelTypeId>,
) -> Result<Vec<(u64, u64, u32, u8)>, TestCaseError> {
    let mut v = Vec::new();
    for item in topo
        .neighbors(NodeId(n), dir, ty)
        .map_err(|e| TestCaseError::fail(format!("neighbors: {e}")))?
    {
        let er = item.map_err(|e| TestCaseError::fail(format!("neighbor item: {e}")))?;
        let tag = match er.dir {
            Direction::Outgoing => 0,
            Direction::Incoming => 1,
            Direction::Both => return Err(TestCaseError::fail("neighbor dir must be primitive")),
        };
        v.push((er.edge.get(), er.other.get(), er.ty.get(), tag));
    }
    v.sort_unstable();
    Ok(v)
}

fn collect_between(
    topo: &impl Topology,
    from: u64,
    into: u64,
    dir: Direction,
    ty: Option<RelTypeId>,
) -> Result<Vec<(u64, u32, u8)>, TestCaseError> {
    let mut v = Vec::new();
    for item in topo
        .edges_between(NodeId(from), NodeId(into), dir, ty)
        .map_err(|e| TestCaseError::fail(format!("edges_between: {e}")))?
    {
        let er = item.map_err(|e| TestCaseError::fail(format!("between item: {e}")))?;
        let tag = match er.dir {
            Direction::Outgoing => 0,
            Direction::Incoming => 1,
            Direction::Both => return Err(TestCaseError::fail("between dir must be primitive")),
        };
        v.push((er.edge.get(), er.ty.get(), tag));
    }
    v.sort_unstable();
    Ok(v)
}

fn assert_parity(
    db: &Database,
    model: &ModelGraph,
    expected_seq: u64,
) -> Result<(), TestCaseError> {
    // ---- exact stats + commit_seq -----------------------------------------------------------
    prop_assert_eq!(se(db.node_count())?, model.node_count());
    prop_assert_eq!(se(db.edge_count())?, model.edge_count());
    prop_assert_eq!(se(db.commit_seq())?, expected_seq);
    for l in 0..LABELS {
        prop_assert_eq!(
            se(db.label_cardinality(LabelId(l)))?,
            model.label_cardinality(l)
        );
    }
    for t in 0..TYPES {
        prop_assert_eq!(se(db.reltype_count(RelTypeId(t)))?, model.reltype_count(t));
    }
    // upper bound, never equality (stale-high after deletes by design)
    prop_assert!(
        se(db.max_degree_upper_bound())? >= model.max_total_degree(),
        "max_degree_upper_bound must be >= actual max total degree"
    );

    let topo = StoreProductTopology::new(se(db.snapshot_read())?);
    let dirs = [Direction::Outgoing, Direction::Incoming, Direction::Both];

    // ---- per-node: labels, props, degree, neighbors -----------------------------------------
    for (&nid, mnode) in &model.nodes {
        let snap = se(db.node(NodeId(nid)))?
            .ok_or_else(|| TestCaseError::fail(format!("live node {nid} missing in engine")))?;
        let mut engine_labels: Vec<u32> = snap.labels.iter().map(|l| l.get()).collect();
        engine_labels.sort_unstable();
        engine_labels.dedup();
        let mut model_labels = mnode.labels.clone();
        model_labels.sort_unstable();
        model_labels.dedup();
        prop_assert_eq!(engine_labels, model_labels, "node {} labels", nid);
        prop_assert_eq!(
            props_repr(&engine_props(&snap.props)),
            props_repr(&mnode.props),
            "node {} props",
            nid
        );

        for &dir in &dirs {
            for ty in std::iter::once(None).chain((0..TYPES).map(Some)) {
                let rt = ty.map(RelTypeId);
                prop_assert_eq!(
                    te(topo.degree(NodeId(nid), dir, rt))?,
                    model.degree(nid, dir, ty),
                    "degree node={} dir={:?} ty={:?}",
                    nid,
                    dir,
                    ty
                );
                prop_assert_eq!(
                    collect_neighbors(&topo, nid, dir, rt)?,
                    model.neighbors(nid, dir, ty),
                    "neighbors node={} dir={:?} ty={:?}",
                    nid,
                    dir,
                    ty
                );
            }
        }
    }

    // ---- per-edge: record fields + props, and edges_between through the E index -------------
    for (&eid, medge) in &model.edges {
        let snap = se(db.edge(EdgeId(eid)))?
            .ok_or_else(|| TestCaseError::fail(format!("live edge {eid} missing in engine")))?;
        prop_assert_eq!(snap.src.get(), medge.src, "edge {} src", eid);
        prop_assert_eq!(snap.dst.get(), medge.dst, "edge {} dst", eid);
        prop_assert_eq!(snap.ty.get(), medge.ty, "edge {} ty", eid);
        prop_assert_eq!(
            props_repr(&engine_props(&snap.props)),
            props_repr(&medge.props),
            "edge {} props",
            eid
        );

        // both orientations of the endpoint pair, every direction, typed + untyped
        for &(a, b) in &[(medge.src, medge.dst), (medge.dst, medge.src)] {
            for &dir in &dirs {
                for ty in std::iter::once(None).chain((0..TYPES).map(Some)) {
                    let rt = ty.map(RelTypeId);
                    prop_assert_eq!(
                        collect_between(&topo, a, b, dir, rt)?,
                        model.edges_between(a, b, dir, ty),
                        "edges_between {}->{} dir={:?} ty={:?}",
                        a,
                        b,
                        dir,
                        ty
                    );
                }
            }
        }
    }

    assert_index_parity(db, model)?;
    Ok(())
}

/// `phase3_prop::index_matches_oracle`: whenever `(TARGET_LABEL, TARGET_PROP)`'s generation is
/// currently `Online`, a `prop_seek` must return exactly the nodes a brute-force filter over the
/// oracle would. A `Building`/absent generation is never seek-offered at all (`prop_seek` returns
/// `Ok(None)`, ADR-060: "only ONLINE is offered to the planner"), so there is nothing to compare in
/// that case -- Building's own per-mutation maintenance correctness is covered by slice 4/6c's
/// dedicated tests, not duplicated here.
/// Returns whether there was an index to compare.
fn assert_index_parity(db: &Database, model: &ModelGraph) -> Result<bool, TestCaseError> {
    let key = IndexKey {
        label: LabelId(TARGET_LABEL),
        prop: PropKeyId(TARGET_PROP),
    };
    let view = se(db.snapshot_read())?;

    let wide_open = Predicate::Range {
        lo: Bound::Unbounded,
        hi: Bound::Unbounded,
    };
    let Some(seek) = prop_seek(&view, key, &wide_open, None)
        .map_err(|e| TestCaseError::fail(format!("prop_seek: {e}")))?
    else {
        return Ok(false);
    };
    let seek_all: BTreeSet<u64> = seek
        .map(|r| r.map(|n| n.get()))
        .collect::<Result<_, _>>()
        .map_err(|e| TestCaseError::fail(format!("prop_seek item: {e}")))?;
    let brute_all: BTreeSet<u64> = model
        .nodes
        .iter()
        .filter(|(_, n)| n.labels.contains(&TARGET_LABEL) && n.props.contains_key(&TARGET_PROP))
        .map(|(&id, _)| id)
        .collect();
    prop_assert_eq!(
        seek_all,
        brute_all.clone(),
        "wide-open range seek must match every node carrying (label={}, prop={})",
        TARGET_LABEL,
        TARGET_PROP
    );

    // A tighter check against one observed value: `1` and `1.0` must group the same way `prop_seek`
    // does (`OrderKey`'s unified numeric domain) via `grax_core::cmp::group_eq`, the same total
    // order `OrderKey` encodes.
    if let Some(&sample_id) = brute_all.iter().next() {
        let sample_value = model.nodes[&sample_id]
            .props
            .get(&TARGET_PROP)
            .expect("in brute_all implies this key is present")
            .clone();
        let seek_eq = prop_seek(&view, key, &Predicate::Eq(sample_value.clone()), None)
            .map_err(|e| TestCaseError::fail(format!("prop_seek eq: {e}")))?
            .expect("Online just confirmed by the wide-open seek above");
        let seek_eq: BTreeSet<u64> = seek_eq
            .map(|r| r.map(|n| n.get()))
            .collect::<Result<_, _>>()
            .map_err(|e| TestCaseError::fail(format!("prop_seek eq item: {e}")))?;
        let brute_eq: BTreeSet<u64> = brute_all
            .iter()
            .filter(|id| {
                group_eq(
                    model.nodes[id].props.get(&TARGET_PROP).unwrap(),
                    &sample_value,
                )
            })
            .copied()
            .collect();
        prop_assert_eq!(
            seek_eq,
            brute_eq,
            "Eq seek must match a brute-force group_eq filter over {:?}",
            sample_value
        );
    }
    Ok(true)
}

/// Creates the target index if there is none and runs every due job to its end.
fn bring_index_online(db: &Database) -> Result<(), TestCaseError> {
    match db.create_index(LabelId(TARGET_LABEL), PropKeyId(TARGET_PROP)) {
        Ok(_) | Err(StorageError::IndexAlreadyExists { .. }) => {}
        Err(e) => return se(Err(e)),
    }
    se(db.reclaim_failed_generations())?;
    loop {
        let due = se(db.due_index_jobs())?;
        if due.is_empty() {
            return Ok(());
        }
        for job_id in due {
            se(db.run_index_job_segment(job_id, INDEX_SEGMENT_BATCH))?;
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

    /// Random op sequences (CRUD **and** index DDL) keep a real `Database` observably equivalent to
    /// the `ModelGraph` oracle after every committed op — through the real `Topology`, exact stats,
    /// `commit_seq`, and (`phase3_prop::index_matches_oracle`) a property-index seek against a
    /// brute-force filter over the oracle whenever the target generation is `Online`.
    #[test]
    fn ops_match_oracle(ops in proptest::collection::vec(arb_op(), 1..24)) {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("prop-oracle").unwrap());
        let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
            .map_err(|error| TestCaseError::fail(error.to_string()))?;
        let db = owned.handle();
        let mut model = ModelGraph::new();
        let mut expected_seq = 0u64;

        for op in &ops {
            let live_nodes: Vec<u64> = model.nodes.keys().copied().collect();
            let live_edges: Vec<u64> = model.edges.keys().copied().collect();
            expected_seq += apply_op(db, &mut model, &live_nodes, &live_edges, op)?;
            assert_parity(db, &model, expected_seq)?;
        }
        // Few random runs leave an index online, so end every run with one.
        bring_index_online(db)?;
        prop_assert!(assert_index_parity(db, &model)?, "the index was not compared");

        owned.close().unwrap();
    }
}

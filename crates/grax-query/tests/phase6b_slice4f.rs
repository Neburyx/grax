//! Phase 6b Slice 4f Pass A: the frozen R16 generator drives two existing R23 indexed consumers.

use std::collections::{BTreeMap, HashMap};

use grax_core::{CancellationToken, EdgeId, ErrorCode, MemoryGovernor, NodeId, PropMap, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, default_caps_for, execute_profile_and_commit, execute_write_and_commit,
    lower_physical, lower_statement, parse_statement, push_down_filters, render_plan,
    select_seed_and_order, BoundStatement, BoundValueAnchorSource, PhysicalOp,
    PhysicalParsedStatement, PhysicalPlan, PhysicalStatement, PlanArg, PlanNode, ProfileOutcome,
    ProfiledNode, SeekAtom, SeekSource, Slot, ValueSource,
};
use grax_storage::{
    Catalog, CatalogRow, Database, IndexState, StoreGraphStats, TopologyReadProduct, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const R16: &str = "UNWIND $rows AS r MATCH (a:Person {key: r.s}) \
                   MATCH (b:Person {key: r.d}) \
                   CREATE (a)-[:KNOWS {weight: r.w}]->(b)";

type Planned = (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>);

fn plan(db: &Database) -> Planned {
    let parsed = parse_statement(R16).expect("frozen R16 statement parses");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("frozen R16 statement binds");
    let (scopes, carried): (Vec<_>, Vec<_>) = match &bound.statement {
        BoundStatement::Query(query) => query
            .segments
            .iter()
            .map(|segment| (segment.scope.clone(), segment.carried.clone()))
            .unzip(),
        _ => panic!("R16 is a query statement"),
    };
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let selected = select_seed_and_order(pushed, &carried, &stats, &catalog, &index)
        .expect("R16 planning succeeds");
    (lower_physical(selected, &index), scopes)
}

fn seed(
    db: &Database,
    keys: &[(i64, usize)],
    index_state: IndexState,
) -> (BTreeMap<i64, Vec<NodeId>>, grax_core::PropKeyId) {
    let write = db.begin_write().unwrap();
    let person = write.intern_label("Person").unwrap();
    let key = write.intern_propkey("key").unwrap();
    write.intern_propkey("weight").unwrap();
    write.intern_reltype("KNOWS").unwrap();
    let mut nodes = BTreeMap::<i64, Vec<NodeId>>::new();
    let mut entries = Vec::new();
    for &(value, multiplicity) in keys {
        for _ in 0..multiplicity {
            let node = write
                .create_node(vec![person], PropMap::from([(key, Value::Int(value))]))
                .unwrap();
            nodes.entry(value).or_default().push(node);
            entries.push((Value::Int(value), node));
        }
    }
    write.commit().unwrap();

    let write = db.begin_write().unwrap();
    let index_id = write.next_index_id().unwrap();
    let generation = write.next_generation(index_id).unwrap();
    write
        .set_index_definition(person, key, index_id, generation)
        .unwrap();
    write
        .set_index_catalog(
            index_id,
            generation,
            &CatalogRow {
                state: index_state,
                error: None,
                watermark: None,
                job_id: None,
            },
        )
        .unwrap();
    for (value, node) in entries {
        let encoded = grax_storage::order_key::encode(&value).unwrap();
        write
            .prop_index_insert(index_id, generation, &encoded, node)
            .unwrap();
    }
    write.commit().unwrap();
    (nodes, key)
}

fn params(rows: impl IntoIterator<Item = (i64, i64, i64)>) -> HashMap<String, Value> {
    HashMap::from([(
        "rows".to_owned(),
        Value::List(
            rows.into_iter()
                .map(|(src, dst, weight)| {
                    Value::Map(BTreeMap::from([
                        ("s".to_owned(), Value::Int(src)),
                        ("d".to_owned(), Value::Int(dst)),
                        ("w".to_owned(), Value::Int(weight)),
                    ]))
                })
                .collect(),
        ),
    )])
}

fn scan_op(physical: &PhysicalParsedStatement) -> &PhysicalOp {
    let PhysicalStatement::Query(query) = &physical.statement else {
        panic!("R16 is a query")
    };
    let PhysicalPlan::Create { input, .. } = query.segments.last().expect("one segment") else {
        panic!("R16 ends in Create")
    };
    let PhysicalPlan::Scan(op) = &**input else {
        panic!("Create input is the composed scan tree")
    };
    op
}

fn assert_correlated_index(applied: &PhysicalOp, unwind_slot: Slot) {
    let PhysicalOp::IndexSeekScan { seek, .. } = applied else {
        panic!("applied R23 descriptor must be IndexSeekScan, got {applied:?}")
    };
    let SeekSource::Conjuncts(atoms) = seek;
    assert_eq!(atoms.len(), 1);
    let SeekAtom::Eq(ValueSource::Correlated(source)) = &atoms[0] else {
        panic!("R23 must carry one correlated equality, got {atoms:?}")
    };
    let slot = match source {
        BoundValueAnchorSource::OtherSlot(slot)
        | BoundValueAnchorSource::OtherField { slot, .. }
        | BoundValueAnchorSource::NodeProperty { slot, .. } => *slot,
    };
    assert_eq!(slot, unwind_slot, "both seeks read the generated row");
}

fn assert_exact_shape(physical: &PhysicalParsedStatement) {
    let PhysicalOp::ApplySeek {
        child: outer_child,
        applied: outer_applied,
        ..
    } = scan_op(physical)
    else {
        panic!("Create must be driven by the outer ApplySeek")
    };
    let PhysicalOp::ApplySeek {
        child: inner_child,
        applied: inner_applied,
        ..
    } = &**outer_child
    else {
        panic!("outer ApplySeek must be driven by the second ApplySeek")
    };
    let PhysicalOp::ApplyUnwind { slot, child, .. } = &**inner_child else {
        panic!("the inner ApplySeek must be driven by ApplyUnwind")
    };
    assert!(child.is_none(), "leading UNWIND has no second root");
    assert_correlated_index(inner_applied, *slot);
    assert_correlated_index(outer_applied, *slot);
}

fn flatten_explain(nodes: &[PlanNode]) -> Vec<(usize, String, Vec<PlanArg>, usize)> {
    fn walk(node: &PlanNode, out: &mut Vec<(usize, String, Vec<PlanArg>, usize)>) {
        out.push((
            node.id,
            node.name.clone(),
            node.args.clone(),
            node.children.len(),
        ));
        for child in &node.children {
            walk(child, out);
        }
    }
    let mut out = Vec::new();
    for node in nodes {
        walk(node, &mut out);
    }
    out
}

fn flatten_profile(nodes: &[ProfiledNode]) -> Vec<(usize, String, Vec<PlanArg>, usize)> {
    fn walk(node: &ProfiledNode, out: &mut Vec<(usize, String, Vec<PlanArg>, usize)>) {
        out.push((
            node.id,
            node.name.clone(),
            node.args.clone(),
            node.children.len(),
        ));
        for child in &node.children {
            walk(child, out);
        }
    }
    let mut out = Vec::new();
    for node in nodes {
        walk(node, &mut out);
    }
    out
}

fn assert_persisted(
    db: &Database,
    nodes: &BTreeMap<i64, Vec<NodeId>>,
    key: grax_core::PropKeyId,
    expected: &[(i64, i64, i64)],
) {
    let weight = db.catalog().unwrap().propkey_id("weight").unwrap().unwrap();
    let view = db.snapshot_read().unwrap();
    let mut actual = Vec::new();
    for (src_key, src_nodes) in nodes {
        for src in src_nodes {
            for item in view.out_cursor(src.get(), None, None).unwrap() {
                let (edge_id, dst, _) = item.unwrap();
                let edge = db.edge(EdgeId(edge_id)).unwrap().unwrap();
                let src_value = db.node(*src).unwrap().unwrap().props[&key].clone();
                let dst_value = db.node(NodeId(dst)).unwrap().unwrap().props[&key].clone();
                let Value::Int(src_value) = src_value else {
                    unreachable!()
                };
                let Value::Int(dst_value) = dst_value else {
                    unreachable!()
                };
                let Value::Int(edge_weight) = &edge.props[&weight] else {
                    unreachable!()
                };
                assert_eq!(src_value, *src_key);
                actual.push((src_value, dst_value, *edge_weight));
            }
        }
    }
    actual.sort_unstable();
    let mut expected = expected.to_vec();
    expected.sort_unstable();
    assert_eq!(actual, expected);
}

#[test]
fn frozen_r16_plan_profile_results_and_reopen_are_exact() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("exact").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let mut keys = Vec::with_capacity(2_000);
    keys.extend((0..1_000).map(|i| (101_000_000 + i, 1)));
    keys.extend((0..1_000).map(|i| (101_001_000 + i, 1)));
    let (nodes, key) = seed(db, &keys, IndexState::Online);
    let planned = plan(db);
    assert_exact_shape(&planned.0);
    let explain = render_plan(&planned.0);
    let rows = (0..1_000)
        .map(|i| (101_000_000 + i, 101_001_000 + i, 7_000 + i))
        .collect::<Vec<_>>();
    let outcome = execute_profile_and_commit(
        &planned.0,
        &planned.1,
        db.begin_write().unwrap(),
        &params(rows.iter().copied()),
        db.database_id(),
        &MemoryGovernor::new(16 << 20),
        default_caps_for(&planned.0),
    );
    let ProfileOutcome::Complete { result, plan } = outcome else {
        panic!("R16 PROFILE must commit: {outcome:?}")
    };
    assert_eq!(
        result.rows.len(),
        1_000,
        "Create preserves one internal result row per generated mutation"
    );
    assert_eq!(
        flatten_explain(&explain.segments),
        flatten_profile(&plan.segments)
    );
    let names = flatten_explain(&explain.segments);
    assert_eq!(
        names
            .iter()
            .filter(|(_, name, _, _)| name == "ApplyUnwind")
            .count(),
        1
    );
    assert_eq!(
        names
            .iter()
            .filter(|(_, name, _, _)| name == "ApplySeek")
            .count(),
        2
    );
    assert!(!names
        .iter()
        .any(|(_, name, _, _)| name == "LabelScan" || name == "Unsupported"));
    assert_persisted(db, &nodes, key, &rows);

    drop(owned);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = owned.handle();
    assert_persisted(reopened, &nodes, key, &rows);
    owned.close().unwrap();
}

#[test]
fn duplicate_anchors_preserve_the_full_cross_product() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("duplicates").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let (nodes, key) = seed(db, &[(1, 2), (2, 3)], IndexState::Online);
    let planned = plan(db);
    execute_write_and_commit(
        &planned.0,
        &planned.1,
        db.begin_write().unwrap(),
        &params([(1, 2, 9)]),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        default_caps_for(&planned.0),
        None,
        None,
    )
    .unwrap();
    assert_eq!(db.edge_count().unwrap(), 6);
    assert_persisted(db, &nodes, key, &[(1, 2, 9); 6]);
    owned.close().unwrap();
}

#[test]
fn cancellation_and_governed_refusal_commit_no_prefix() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("refusal").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    seed(db, &[(1, 1), (2, 1)], IndexState::Online);
    let planned = plan(db);
    let token = CancellationToken::new();
    token.cancel();
    let error = execute_write_and_commit(
        &planned.0,
        &planned.1,
        db.begin_write().unwrap(),
        &params([(1, 2, 9)]),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        default_caps_for(&planned.0),
        Some(&token),
        None,
    )
    .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Cancelled);
    assert_eq!(db.edge_count().unwrap(), 0);

    let error = execute_write_and_commit(
        &planned.0,
        &planned.1,
        db.begin_write().unwrap(),
        &params([(1, 2, 9)]),
        db.database_id(),
        &MemoryGovernor::new(0),
        default_caps_for(&planned.0),
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(error.code(), ErrorCode::ResourceLimit);
    assert_eq!(db.edge_count().unwrap(), 0);
    drop(owned);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::open_with_limits(
            path,
            WriteLimits {
                // One non-self-loop edge charges 8 mutations under schema v2. This admits the first
                // row's complete edge (8) and refuses the second (16), proving rollback of a real
                // prefix; the constant brackets the per-edge charge rather than equalling it.
                max_write_mutations: 15,
                ..WriteLimits::default()
            },
        )
    })
    .unwrap();
    let tight = owned.handle();
    let error = execute_write_and_commit(
        &planned.0,
        &planned.1,
        tight.begin_write().unwrap(),
        &params([(1, 2, 9), (1, 2, 10)]),
        tight.database_id(),
        &MemoryGovernor::new(1 << 20),
        default_caps_for(&planned.0),
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(error.code(), ErrorCode::WriteTooLarge);
    assert_eq!(tight.edge_count().unwrap(), 0);
    drop(owned);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = owned.handle();
    assert_eq!(reopened.edge_count().unwrap(), 0);
    owned.close().unwrap();
}

#[test]
fn missing_endpoint_index_refuses_instead_of_scanning() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("missing-index").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let person = write.intern_label("Person").unwrap();
    let key = write.intern_propkey("key").unwrap();
    write.intern_propkey("weight").unwrap();
    write.intern_reltype("KNOWS").unwrap();
    for value in [1, 2] {
        write
            .create_node(vec![person], PropMap::from([(key, Value::Int(value))]))
            .unwrap();
    }
    write.commit().unwrap();

    assert_index_refusal(db);
    owned.close().unwrap();
}

#[test]
fn non_online_endpoint_index_refuses_instead_of_scanning() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("building-index").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    seed(db, &[(1, 1), (2, 1)], IndexState::Building);
    assert_index_refusal(db);
    owned.close().unwrap();
}

fn assert_index_refusal(db: &Database) {
    let planned = plan(db);
    let rendered = flatten_explain(&render_plan(&planned.0).segments);
    assert!(
        rendered.iter().any(|(_, name, _, _)| name == "Unsupported"),
        "an endpoint without an online index must refuse: {rendered:?}"
    );
    assert!(!rendered
        .iter()
        .any(|(_, name, _, _)| { matches!(name.as_str(), "LabelScan" | "ApplySeek") }));
    let error = execute_write_and_commit(
        &planned.0,
        &planned.1,
        db.begin_write().unwrap(),
        &params([(1, 2, 9)]),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        default_caps_for(&planned.0),
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(error.code(), ErrorCode::UnsupportedStatement);
    assert_eq!(db.edge_count().unwrap(), 0);
}

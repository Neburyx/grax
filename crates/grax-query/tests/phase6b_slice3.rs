//! Core-P6B Slice 3, sub-slice 3a gate: inline statement-resolved equality promotion.
//!
//! `phase6b_gate::seek_inline_parameter` — an inline pattern-property equality against a statement
//! parameter, `(n:Person {key: $k})`, selects an `ONLINE` index seek exactly like the equivalent
//! literal form, with the parameter resolved once before cursor creation (the once-per-compile,
//! never-once-per-row proof lives in `crates/grax-query/src/execute.rs`'s own same-module
//! `inline_parameter_resolution_tests`, since it needs a `#[cfg(test)]`-only counter that is not
//! part of this crate's public API). This file proves the plan-shape and result side end-to-end
//! against a real on-disk `Database`, following `phase4_exec.rs`/`phase4_seed.rs`'s established
//! full-pipeline test style.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{
    CancellationToken, Deadline, ErrorCode, LabelId, MemoryGovernor, NodeId, PropKeyId, PropMap,
    Value,
};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_profile, execute_profile_and_commit,
    execute_profile_controlled, execute_write_and_commit, lower_physical, lower_statement,
    parse_statement, push_down_filters, render_plan, select_seed_and_order, BindError,
    BoundParsedStatement, BoundStatement, BoundValueAnchorSource, ExecError, ExprKind, PhysicalOp,
    PhysicalParsedStatement, PhysicalPlan, PhysicalStatement, PlanArg, PlanNode, PlanStep,
    ProfileOutcome, ProfiledNode, ResultSet, SeedKind, SeekAtom, SeekSource, Slot, ValueSource,
};
use grax_storage::{
    Catalog, CatalogRow, Database, IndexState, QueryReadProduct, RefCatalog, SnapshotRead,
    StorageError, StoreGraphStats, TopologyReadProduct,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;

/// Registers **one** `Online` `(label, prop)` index generation carrying every `(value, node)` entry
/// given — a single call per `(label, prop)` pair. Calling this more than once for the same pair
/// would `set_index_definition` a fresh generation each time, silently orphaning the previous
/// generation's own entries (they'd no longer be the one `is_online`/`prop_seek` resolves to).
fn seed_online_index(
    db: &Database,
    label: LabelId,
    prop: PropKeyId,
    entries: &[(Value, NodeId)],
) -> (grax_storage::IndexId, grax_storage::Generation) {
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(label, prop, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    for (value, node) in entries {
        let enc = grax_storage::order_key::encode(value).unwrap();
        w.prop_index_insert(index_id, generation, &enc, *node)
            .unwrap();
    }
    w.commit().unwrap();
    (index_id, generation)
}

/// Registers a `(label, prop)` index generation still `Building` -- never offered to the planner as
/// a seek source (ADR-060) -- carrying the same entries `seed_online_index` would, so a test can
/// prove a pushed equality over a not-yet-`Online` index falls back to a full scan rather than an
/// `IndexSeekScan`, while execution still returns correct results via the residual filter.
fn seed_building_index(
    db: &Database,
    label: LabelId,
    prop: PropKeyId,
    entries: &[(Value, NodeId)],
) {
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(label, prop, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Building,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    for (value, node) in entries {
        let enc = grax_storage::order_key::encode(value).unwrap();
        w.prop_index_insert(index_id, generation, &enc, *node)
            .unwrap();
    }
    w.commit().unwrap();
}

/// Plans (and, for [`run_parsed`], also executes) against exactly **one** already-taken
/// explicit read product, via [`grax_storage::RefCatalog`] -- the same "one held snapshot backs
/// binding, planning, and execution" shape `grax::db::run_read_on` uses in production (its own doc:
/// "the execution catalog borrows the same held snapshot the topology reads through"). `RefCatalog`
/// (unlike `Database::catalog`'s `StoreCatalog`) deliberately never consults the shared dictionary
/// cache, so it is genuinely snapshot-faithful even for a name interned after this view was taken --
/// exactly the property `seek_pushed_where`'s own snapshot-fidelity tests below need to exercise.
fn physical_plan_over<R: QueryReadProduct>(
    _db: &Database,
    view: &R,
    parsed: &grax_query::ParsedStatement,
) -> PhysicalParsedStatement {
    let catalog = RefCatalog::new(view);
    let bound = bind_statement(parsed, &catalog).expect("must bind");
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
    let stats = StoreGraphStats::new(view);
    let index = PropIndex::new(view);
    let seeded = select_seed_and_order(pushed, &carried, &stats, &catalog, &index)
        .expect("planning must not fail");
    lower_physical(seeded, &index)
}

fn physical_plan(db: &Database, parsed: &grax_query::ParsedStatement) -> PhysicalParsedStatement {
    let view = db.snapshot_read().unwrap();
    physical_plan_over(db, &view, parsed)
}

/// Takes ownership of `view` (moved into the `StoreProductTopology` it constructs first), then derives
/// `catalog`/`stats`/`index` from `topo.read()` -- a *reference* into that same owned view -- so
/// binding, planning, and execution all read through the identical snapshot, exactly mirroring
/// `grax::db::run_read_on`'s own "the execution catalog borrows the same held snapshot the topology
/// reads through" shape.
fn run_parsed_over<R>(
    db: &Database,
    view: R,
    parsed: &grax_query::ParsedStatement,
    params: &HashMap<String, Value>,
) -> Result<ResultSet, ExecError>
where
    R: QueryReadProduct + TopologyReadProduct,
{
    let topo = StoreProductTopology::new(view);
    let view = topo.read();
    let catalog = RefCatalog::new(view);
    let bound = bind_statement(parsed, &catalog).expect("must bind");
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
    let stats = StoreGraphStats::new(view);
    let index = PropIndex::new(view);
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);

    let gov = MemoryGovernor::new(1 << 20);
    execute(
        &physical,
        &scopes,
        &topo,
        &catalog,
        params,
        db.database_id(),
        &gov,
        Caps::default(),
    )
}

fn run_parsed(
    db: &Database,
    parsed: &grax_query::ParsedStatement,
    params: &HashMap<String, Value>,
) -> Result<ResultSet, ExecError> {
    let view = db.snapshot_read().unwrap();
    run_parsed_over(db, view, parsed, params)
}

fn run(db: &Database, src: &str, params: &HashMap<String, Value>) -> Result<ResultSet, ExecError> {
    let parsed = parse_statement(src).expect("must parse");
    run_parsed(db, &parsed, params)
}

fn run_write_and_commit(db: &Database, src: &str) -> Result<ResultSet, ExecError> {
    run_write_and_commit_with_params(db, src, &HashMap::new())
}

fn run_write_and_commit_with_params(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
) -> Result<ResultSet, ExecError> {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
        match &bound.statement {
            BoundStatement::Query(query) => query
                .segments
                .iter()
                .map(|segment| (segment.scope.clone(), segment.carried.clone()))
                .unzip(),
            _ => (Vec::new(), Vec::new()),
        };
    let pushed = push_down_filters(lower_statement(&bound), &scopes);
    let write = db.begin_write().unwrap();
    let view = write.local_read();
    let seeded = select_seed_and_order(
        pushed,
        &carried,
        &StoreGraphStats::new(&view),
        &catalog,
        &PropIndex::new(&view),
    )
    .expect("planning must not fail");
    let physical = lower_physical(seeded, &PropIndex::new(&view));
    execute_write_and_commit(
        &physical,
        &scopes,
        write,
        params,
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        Caps::default(),
        None,
        None,
    )
}

/// Unwraps down to the pattern tree's own scan/seek leaf, past whatever `Projection`/`Selection`
/// wrapper `RETURN`/`WHERE` added on top -- mirrors `phase4_physical.rs`'s own `only_segment_op`.
fn seed_scan_of(plan: &PhysicalPlan) -> &PhysicalOp {
    match plan {
        PhysicalPlan::Scan(op) => op,
        PhysicalPlan::Projection { input, .. }
        | PhysicalPlan::Selection { input, .. }
        | PhysicalPlan::Aggregate { input, .. }
        | PhysicalPlan::OrderBy { input, .. }
        | PhysicalPlan::Skip { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Create { input, .. }
        | PhysicalPlan::SetProp { input, .. }
        | PhysicalPlan::Remove { input, .. }
        | PhysicalPlan::Delete { input, .. } => seed_scan_of(input),
    }
}

fn node_ids(rs: &ResultSet) -> Vec<u64> {
    let mut ids: Vec<u64> = rs
        .rows
        .iter()
        .map(|row| match &row[0] {
            grax_core::ResultCell::Node(n) => n.id.get(),
            other => panic!("expected a node column, got {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// Locates the first inline pattern-property's `Expr` in `parsed`'s first `MATCH`'s first pattern's
/// start node, and replaces it in place. Used only to construct a non-indexable-value **literal**
/// scenario (`Value::Bytes`/`Map`/a bare `Value::List`). Real parsed text produces other
/// `ExprKind::Literal` variants (see `crate::ast`), so this helper exercises
/// `index_seek_candidate`'s literal branch by constructing that node directly as a hand-built AST.
/// `ParsedStatement`/`Expr`/`NodePattern`
/// are all public and mutable for exactly this kind of engine-level construction.
fn set_first_inline_prop_literal(parsed: &mut grax_query::ParsedStatement, value: Value) {
    let grax_query::Statement::Query(q) = &mut parsed.statement else {
        panic!("expected a Query statement");
    };
    let m = q.matches.first_mut().expect("fixture must have a MATCH");
    let p = m.patterns.first_mut().expect("fixture must have a pattern");
    let (_, expr) = p
        .start
        .props
        .first_mut()
        .expect("fixture's start node must have an inline property");
    expr.kind = ExprKind::Literal(value);
}

fn bind_over(db: &Database, source: &str) -> Result<BoundParsedStatement, BindError> {
    let parsed = parse_statement(source).expect("must parse");
    let catalog = db.catalog().unwrap();
    bind_statement(&parsed, &catalog)
}

fn logical_plan(
    db: &Database,
    parsed: &grax_query::ParsedStatement,
) -> grax_query::LogicalParsedStatement {
    let view = db.snapshot_read().unwrap();
    let catalog = RefCatalog::new(&view);
    let bound = bind_statement(parsed, &catalog).expect("must bind");
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
        match &bound.statement {
            BoundStatement::Query(q) => q
                .segments
                .iter()
                .map(|s| (s.scope.clone(), s.carried.clone()))
                .unzip(),
            _ => (Vec::new(), Vec::new()),
        };
    let logical = push_down_filters(lower_statement(&bound), &scopes);
    select_seed_and_order(
        logical,
        &carried,
        &StoreGraphStats::new(&view),
        &catalog,
        &PropIndex::new(&view),
    )
    .expect("planning must not fail")
}

#[test]
fn anchor_handoff_carries_complete_sources_and_preserves_the_marker() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("anchor-handoff").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    w.intern_reltype("R").unwrap();
    w.commit().unwrap();

    let assert_one =
        |source: &str,
         expected_source: &dyn Fn(&BoundValueAnchorSource, &grax_query::BoundQuery)| {
            let bound = bind_over(db, source).expect("value-anchor form must bind");
            let BoundStatement::Query(query) = &bound.statement else {
                panic!("expected query")
            };
            let segment = query.segments.last().expect("fixture has a final segment");
            let admission = segment
                .pattern
                .unsupported_independent_anchor
                .as_ref()
                .expect("value-anchor form must retain its admission");
            assert_eq!(admission.bridge, None);
            let [anchor] = admission.value_anchors.as_slice() else {
                panic!("expected one complete value-anchor fact, got {admission:?}")
            };
            assert_eq!(anchor.target_property, key);
            assert_eq!(
                segment.scope.get("a").copied(),
                Some(anchor.target_slot),
                "target slot is the binder-resolved slot for a"
            );
            expected_source(&anchor.source, query);

            let parsed = parse_statement(source).unwrap();
            let physical = physical_plan(db, &parsed);
            let PhysicalStatement::Query(query) = &physical.statement else {
                panic!("expected physical query")
            };
            assert!(matches!(
                seed_scan_of(query.segments.last().unwrap()),
                PhysicalOp::Unsupported { .. }
            ));
        };

    assert_one(
        "WITH 1 AS k MATCH (a:Person {key: k}) RETURN a",
        &|source, query| {
            let source_slot = query.segments[0].projection.as_ref().unwrap().introduces[0].1;
            assert_eq!(source, &BoundValueAnchorSource::OtherSlot(source_slot));
        },
    );
    assert_one(
        "WITH $map AS m MATCH (a:Person {key: m.key}) RETURN a",
        &|source, query| {
            let source_slot = query.segments[0].projection.as_ref().unwrap().introduces[0].1;
            assert_eq!(
                source,
                &BoundValueAnchorSource::OtherField {
                    slot: source_slot,
                    field: "key".to_string(),
                }
            );
        },
    );
    assert_one(
        "MATCH (c:Person) WITH c MATCH (a:Person {key: c.key}) RETURN a",
        &|source, query| {
            let source_slot = query.segments[0].projection.as_ref().unwrap().introduces[0].1;
            assert_eq!(
                source,
                &BoundValueAnchorSource::NodeProperty {
                    slot: source_slot,
                    property: grax_query::BoundPropKey::Known(key),
                }
            );
        },
    );
    assert_one(
        "WITH 1 AS k MATCH (a:Person) WHERE a.key = k RETURN a",
        &|source, query| {
            let source_slot = query.segments[0].projection.as_ref().unwrap().introduces[0].1;
            assert_eq!(source, &BoundValueAnchorSource::OtherSlot(source_slot));
        },
    );
    assert_one(
        "WITH 1 AS k MATCH (a:Person) WHERE k = a.key RETURN a",
        &|source, query| {
            let source_slot = query.segments[0].projection.as_ref().unwrap().introduces[0].1;
            assert_eq!(source, &BoundValueAnchorSource::OtherSlot(source_slot));
        },
    );

    let correlated_bridge = bind_over(
        db,
        "WITH 1 AS k MATCH (a:Person {key: 5}), (b:Person {key: k}) CREATE (a)-[:R]->(b)",
    )
    .unwrap();
    let BoundStatement::Query(query) = &correlated_bridge.statement else {
        panic!("expected query")
    };
    let segment = query.segments.last().unwrap();
    let admission = segment
        .pattern
        .unsupported_independent_anchor
        .as_ref()
        .unwrap();
    assert_eq!(
        admission.bridge,
        Some((segment.scope["a"], segment.scope["b"]))
    );
    let [anchor] = admission.value_anchors.as_slice() else {
        panic!("expected one complete correlated bridge fact")
    };
    assert_eq!(anchor.target_slot, segment.scope["b"]);
    assert_eq!(anchor.target_property, key);
    assert_eq!(
        anchor.source,
        BoundValueAnchorSource::OtherSlot(segment.scope["k"])
    );
    let parsed = parse_statement(
        "WITH 1 AS k MATCH (a:Person {key: 5}), (b:Person {key: k}) CREATE (a)-[:R]->(b)",
    )
    .unwrap();
    let PhysicalStatement::Query(physical) = physical_plan(db, &parsed).statement else {
        panic!("expected physical query")
    };
    assert!(matches!(
        seed_scan_of(physical.segments.last().unwrap()),
        PhysicalOp::Unsupported { .. }
    ));

    let carried_endpoint = bind_over(
        db,
        "MATCH (a:Person {key: 1}) WITH a, 2 AS k \
         MATCH (a:Person {key: k}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)",
    )
    .unwrap();
    let BoundStatement::Query(query) = &carried_endpoint.statement else {
        panic!("expected query")
    };
    let admission = query
        .segments
        .last()
        .unwrap()
        .pattern
        .unsupported_independent_anchor
        .as_ref()
        .unwrap();
    assert!(
        admission.value_anchors.is_empty(),
        "a correlated equality on a carried/re-matched bridge endpoint is residual-only"
    );

    for source in [
        "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)",
        "MATCH (a:Person {key: $a}), (b:Person {key: $b}) CREATE (a)-[:R]->(b)",
    ] {
        let uncorrelated_bridge = bind_over(db, source).unwrap();
        let BoundStatement::Query(query) = &uncorrelated_bridge.statement else {
            panic!("expected query")
        };
        let segment = query.segments.last().unwrap();
        let admission = segment
            .pattern
            .unsupported_independent_anchor
            .as_ref()
            .unwrap();
        assert_eq!(
            admission.bridge,
            Some((segment.scope["a"], segment.scope["b"]))
        );
        assert!(admission.value_anchors.is_empty());
        let parsed = parse_statement(source).unwrap();
        let PhysicalStatement::Query(physical) = physical_plan(db, &parsed).statement else {
            panic!("expected physical query")
        };
        assert!(matches!(
            seed_scan_of(physical.segments.last().unwrap()),
            PhysicalOp::ApplySeek { .. }
        ));
    }

    let unknown = bind_over(
        db,
        "WITH 1 AS k MATCH (a:Person {not_in_catalog: k}) RETURN a",
    )
    .unwrap();
    let BoundStatement::Query(query) = &unknown.statement else {
        panic!("expected query")
    };
    let admission = query
        .segments
        .last()
        .unwrap()
        .pattern
        .unsupported_independent_anchor
        .as_ref()
        .unwrap();
    assert!(admission.value_anchors.is_empty());
    let parsed =
        parse_statement("WITH 1 AS k MATCH (a:Person {not_in_catalog: k}) RETURN a").unwrap();
    let PhysicalStatement::Query(physical) = physical_plan(db, &parsed).statement else {
        panic!("expected physical query")
    };
    assert!(matches!(
        seed_scan_of(physical.segments.last().unwrap()),
        PhysicalOp::Unsupported { .. }
    ));

    let missing_source_property = bind_over(
        db,
        "MATCH (c:Person) WITH c MATCH (a:Person {key: c.not_in_catalog}) RETURN a",
    )
    .unwrap();
    let BoundStatement::Query(query) = &missing_source_property.statement else {
        panic!("expected query")
    };
    let [anchor] = query
        .segments
        .last()
        .unwrap()
        .pattern
        .unsupported_independent_anchor
        .as_ref()
        .unwrap()
        .value_anchors
        .as_slice()
    else {
        panic!("expected one value-anchor fact")
    };
    assert!(matches!(
        &anchor.source,
        BoundValueAnchorSource::NodeProperty {
            property: grax_query::BoundPropKey::Unknown(name),
            ..
        } if name == "not_in_catalog"
    ));

    assert!(matches!(
        bind_over(
            db,
            "WITH $map AS m MATCH (a:Person {key: m.inner.key}) RETURN a"
        ),
        Err(BindError::PatternNotConnected { .. })
    ));
    assert!(matches!(
        bind_over(
            db,
            "WITH 1 AS j, 2 AS k MATCH (a:Person {key: j}), (b:Person {key: k}) RETURN a, b"
        ),
        Err(BindError::PatternNotConnected { .. })
    ));

    owned.close().unwrap();
}

fn value_anchored_component_seeding() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("value-anchored-seeding").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let driver = w.intern_label("Driver").unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    w.commit().unwrap();

    let d = db
        .create_node(vec![driver], PropMap::from([(key, Value::Int(7))]))
        .unwrap();
    let a = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(7))]))
        .unwrap();
    let source = "MATCH (d:Driver) WITH d MATCH (a:Person {key: d.key}) RETURN a";
    let parsed = parse_statement(source).unwrap();

    let without_index = physical_plan(db, &parsed);
    let PhysicalStatement::Query(query) = &without_index.statement else {
        panic!("expected query")
    };
    assert!(matches!(
        seed_scan_of(query.segments.last().unwrap()),
        PhysicalOp::Unsupported { .. }
    ));

    seed_online_index(db, person, key, &[(Value::Int(7), a)]);
    let logical = logical_plan(db, &parsed);
    let grax_query::LogicalStatement::Query(query) = &logical.statement else {
        panic!("expected query")
    };
    let mut leaf = query.segments.last().unwrap();
    while let grax_query::LogicalPlan::Projection { input, .. }
    | grax_query::LogicalPlan::Selection { input, .. } = leaf
    {
        leaf = input;
    }
    let grax_query::LogicalPlan::ApplySeek { graph, .. } = leaf else {
        panic!("expected logical ApplySeek, got {leaf:?}")
    };
    assert!(matches!(
        graph.order.as_slice(),
        [PlanStep::Seed {
            kind: SeedKind::ValueAnchored,
            ..
        }]
    ));

    let physical = physical_plan(db, &parsed);
    let PhysicalStatement::Query(query) = &physical.statement else {
        panic!("expected query")
    };
    let PhysicalOp::ApplySeek { child, applied, .. } = seed_scan_of(query.segments.last().unwrap())
    else {
        panic!("expected physical ApplySeek")
    };
    assert!(matches!(&**child, PhysicalOp::Unit { .. }));
    assert!(matches!(
        &**applied,
        PhysicalOp::IndexSeekScan {
            key: seek_key,
            seek: SeekSource::Conjuncts(atoms),
            ..
        } if *seek_key == grax_index::IndexKey { label: person, prop: key }
            && matches!(atoms.as_slice(), [SeekAtom::Eq(ValueSource::Correlated(
                BoundValueAnchorSource::NodeProperty { slot: _, property: grax_query::BoundPropKey::Known(source_key) }
            ))] if *source_key == key)
    ));
    assert_eq!(
        node_ids(&run(db, source, &HashMap::new()).unwrap()),
        vec![a.get()]
    );
    assert_ne!(d, a);

    owned.close().unwrap();
}

fn seek_correlated_row() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("seek-correlated-row").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let driver = w.intern_label("Driver").unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    w.commit().unwrap();

    for value in [1, 2] {
        db.create_node(vec![driver], PropMap::from([(key, Value::Int(value))]))
            .unwrap();
    }
    let a1 = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
        .unwrap();
    let a2 = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(2))]))
        .unwrap();
    seed_online_index(db, person, key, &[(Value::Int(1), a1), (Value::Int(2), a2)]);

    for source in [
        "MATCH (d:Driver) WITH d MATCH (a:Person {key: d.key}) RETURN a",
        "MATCH (d:Driver) WITH d.key AS k MATCH (a:Person {key: k}) RETURN a",
        "MATCH (d:Driver) WITH properties(d) AS m MATCH (a:Person {key: m.key}) RETURN a",
        "MATCH (d:Driver) WITH d MATCH (a:Person) WHERE a.key = d.key RETURN a",
        "MATCH (d:Driver) WITH d MATCH (a:Person) WHERE d.key = a.key RETURN a",
    ] {
        assert_eq!(
            node_ids(&run(db, source, &HashMap::new()).expect("correlated seek must execute")),
            vec![a1.get(), a2.get()],
            "source form: {source}"
        );
    }

    owned.close().unwrap();
}

fn seek_correlated_edge_cases() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("seek-correlated-edge-cases").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let driver = w.intern_label("Driver").unwrap();
    let person = w.intern_label("Person").unwrap();
    let active = w.intern_label("Active").unwrap();
    let key = w.intern_propkey("key").unwrap();
    let keep = w.intern_propkey("keep").unwrap();
    w.commit().unwrap();

    for props in [
        PropMap::from([(key, Value::Int(1))]),
        PropMap::new(),
        PropMap::from([(key, Value::Null)]),
        PropMap::from([(key, Value::List(vec![Value::Int(1)]))]),
        PropMap::from([(
            key,
            Value::Map(BTreeMap::from([("nested".to_string(), Value::Int(1))])),
        )]),
        PropMap::from([(key, Value::Int(2))]),
    ] {
        db.create_node(vec![driver], props).unwrap();
    }

    let p1 = db
        .create_node(
            vec![person, active],
            PropMap::from([(key, Value::Int(1)), (keep, Value::Bool(true))]),
        )
        .unwrap();
    let p1_duplicate = db
        .create_node(
            vec![person, active],
            PropMap::from([(key, Value::Int(1)), (keep, Value::Bool(false))]),
        )
        .unwrap();
    let p2 = db
        .create_node(
            vec![person, active],
            PropMap::from([(key, Value::Int(2)), (keep, Value::Bool(true))]),
        )
        .unwrap();
    let wrong_label = db
        .create_node(
            vec![person],
            PropMap::from([(key, Value::Int(1)), (keep, Value::Bool(true))]),
        )
        .unwrap();

    // Capture the semantic oracle before the index exists, so it necessarily uses ordinary scans
    // and cannot share a corrupt/stale index failure mode with the correlated path under test.
    let literal_one = run(db, "MATCH (a:Person {key: 1}) RETURN a", &HashMap::new()).unwrap();
    let literal_two = run(db, "MATCH (a:Person {key: 2}) RETURN a", &HashMap::new()).unwrap();
    let mut expected_rows: Vec<Vec<u8>> = literal_one
        .rows
        .into_iter()
        .chain(literal_two.rows)
        .map(|row| format!("{row:?}").into_bytes())
        .collect();
    expected_rows.sort();

    seed_online_index(
        db,
        person,
        key,
        &[
            (Value::Int(1), p1),
            (Value::Int(1), p1_duplicate),
            (Value::Int(2), p2),
            (Value::Int(1), wrong_label),
            // Deliberately stale/overinclusive: p2's stored key is 2.
            (Value::Int(1), p2),
        ],
    );

    let correlated = run(
        db,
        "MATCH (d:Driver) WITH d MATCH (a:Person {key: d.key}) RETURN a",
        &HashMap::new(),
    )
    .expect("row-local empty values must not fail");
    assert_eq!(
        node_ids(&correlated),
        vec![p1.get(), p1_duplicate.get(), p2.get(), wrong_label.get()]
    );

    let mut actual_rows: Vec<Vec<u8>> = correlated
        .rows
        .into_iter()
        .map(|row| format!("{row:?}").into_bytes())
        .collect();
    actual_rows.sort();
    assert_eq!(actual_rows, expected_rows);

    let entity_source = run(
        db,
        "MATCH (d:Driver) WITH coalesce(d) AS k MATCH (a:Person {key: k}) RETURN a",
        &HashMap::new(),
    )
    .expect("an entity-valued OtherSlot is row-locally unusable, not an execution error");
    assert!(entity_source.rows.is_empty());

    let residual = run(
        db,
        "MATCH (d:Driver) WITH d MATCH (a:Person:Active {key: d.key}) \
         WHERE a.keep = true RETURN a",
        &HashMap::new(),
    )
    .unwrap();
    assert_eq!(node_ids(&residual), vec![p1.get(), p2.get()]);

    for value in [
        Value::Null,
        Value::List(vec![Value::Int(1)]),
        Value::Map(BTreeMap::from([("key".to_string(), Value::Int(1))])),
        Value::Bytes(vec![1, 2, 3]),
    ] {
        let params = HashMap::from([("v".to_string(), value)]);
        let result = run(
            db,
            "WITH $v AS k MATCH (a:Person {key: k}) RETURN a",
            &params,
        )
        .expect("non-indexable correlated values are empty, not errors");
        assert!(result.rows.is_empty());
    }

    let missing_map = HashMap::from([(
        "m".to_string(),
        Value::Map(BTreeMap::from([("other".to_string(), Value::Int(1))])),
    )]);
    assert!(run(
        db,
        "WITH $m AS m MATCH (a:Person {key: m.key}) RETURN a",
        &missing_map,
    )
    .unwrap()
    .rows
    .is_empty());
    assert!(run(
        db,
        "MATCH (d:Driver) WITH d MATCH (a:Person {key: d.unknown}) RETURN a",
        &HashMap::new(),
    )
    .unwrap()
    .rows
    .is_empty());

    owned.close().unwrap();
}

#[test]
fn correlated_selection_is_total_canonical_and_residual_safe() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("correlated-total-selection").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let driver = w.intern_label("Driver").unwrap();
    let person = w.intern_label("Person").unwrap();
    let active = w.intern_label("Active").unwrap();
    let key = w.intern_propkey("key").unwrap();
    let alt = w.intern_propkey("alt").unwrap();
    let keep = w.intern_propkey("keep").unwrap();
    w.commit().unwrap();

    db.create_node(
        vec![driver],
        PropMap::from([(key, Value::Int(1)), (alt, Value::Int(9))]),
    )
    .unwrap();
    let winner = db
        .create_node(
            vec![person, active],
            PropMap::from([
                (key, Value::Int(1)),
                (alt, Value::Int(9)),
                (keep, Value::Bool(true)),
            ]),
        )
        .unwrap();
    let losing_residual = db
        .create_node(
            vec![person, active],
            PropMap::from([
                (key, Value::Int(2)),
                (alt, Value::Int(9)),
                (keep, Value::Bool(true)),
            ]),
        )
        .unwrap();
    let stale_winner = db
        .create_node(
            vec![person, active],
            PropMap::from([
                (key, Value::Int(1)),
                (alt, Value::Int(8)),
                (keep, Value::Bool(true)),
            ]),
        )
        .unwrap();

    let oracle = run(
        db,
        "MATCH (a:Person:Active {key: 1, alt: 9}) WHERE a.keep = true RETURN a",
        &HashMap::new(),
    )
    .unwrap();
    assert_eq!(node_ids(&oracle), vec![winner.get()]);

    // `key` estimates two rows per distinct value while `alt` estimates one, so `alt` wins
    // independently of occurrence order. The Active/alt index ties Person/alt and exercises the
    // final label-id tie-break. Both selected and losing predicates remain residual checks.
    seed_online_index(
        db,
        person,
        key,
        &[
            (Value::Int(1), winner),
            (Value::Int(1), stale_winner),
            (Value::Int(2), losing_residual),
            (Value::Int(2), winner),
        ],
    );
    seed_online_index(
        db,
        person,
        alt,
        &[
            (Value::Int(9), winner),
            // Deliberately overinclusive entries prove both the losing key equality and the
            // selected alt equality are still evaluated as residuals.
            (Value::Int(9), losing_residual),
            (Value::Int(9), stale_winner),
            (Value::Int(8), stale_winner),
            (Value::Int(7), losing_residual),
        ],
    );
    seed_online_index(
        db,
        active,
        alt,
        &[
            (Value::Int(9), winner),
            (Value::Int(9), losing_residual),
            (Value::Int(9), stale_winner),
            (Value::Int(8), stale_winner),
            (Value::Int(7), losing_residual),
        ],
    );

    let sources = [
        "MATCH (d:Driver) WITH d MATCH (a:Person:Active {key: d.key, alt: d.alt}) \
         WHERE a.keep = true RETURN a",
        "MATCH (d:Driver) WITH d MATCH (a:Person:Active {alt: d.alt, key: d.key}) \
         WHERE a.keep = true RETURN a",
    ];
    let plans: Vec<_> = sources
        .iter()
        .map(|source| physical_plan(db, &parse_statement(source).unwrap()))
        .collect();
    assert_eq!(
        render_plan(&plans[0]),
        render_plan(&physical_plan(db, &parse_statement(sources[0]).unwrap())),
        "repeated planning must be byte-stable"
    );

    let selected_source = |plan: &PhysicalParsedStatement| {
        let PhysicalStatement::Query(query) = &plan.statement else {
            panic!("expected query")
        };
        let PhysicalOp::ApplySeek { applied, .. } = seed_scan_of(query.segments.last().unwrap())
        else {
            panic!("expected ApplySeek")
        };
        let PhysicalOp::IndexSeekScan { key, seek, .. } = &**applied else {
            panic!("expected correlated IndexSeekScan")
        };
        (*key, format!("{seek:?}"))
    };
    assert_eq!(
        selected_source(&plans[0]),
        selected_source(&plans[1]),
        "equivalent reordered occurrences must retain the same canonical seek source"
    );

    let PhysicalStatement::Query(query) = &plans[0].statement else {
        panic!("expected query")
    };
    match seed_scan_of(query.segments.last().unwrap()) {
        PhysicalOp::ApplySeek { applied, .. } => match &**applied {
            PhysicalOp::IndexSeekScan {
                key: selected,
                seek: SeekSource::Conjuncts(atoms),
                prop_filters,
                pushed_where,
                ..
            } => {
                assert_eq!(
                    *selected,
                    grax_index::IndexKey {
                        label: person,
                        prop: alt
                    }
                );
                assert_eq!(atoms.len(), 1);
                assert_eq!(
                    prop_filters.len(),
                    2,
                    "both inline equalities remain residual"
                );
                assert_eq!(pushed_where.len(), 1, "the keep predicate remains residual");
            }
            other => panic!("expected a correlated index seek, got {other:?}"),
        },
        other => panic!("expected ApplySeek, got {other:?}"),
    }

    for source in sources {
        assert_eq!(
            node_ids(&run(db, source, &HashMap::new()).unwrap()),
            node_ids(&oracle),
            "correlated selection must equal the pre-index scan oracle"
        );
    }
    owned.close().unwrap();
}

#[test]
fn correlated_equality_group_is_canonical_and_disagreement_is_row_local() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("correlated-equality-group").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let driver = w.intern_label("Driver").unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    let other = w.intern_propkey("other").unwrap();
    w.commit().unwrap();

    // Only the first driving row has agreeing sources. The second must make its own applied leg
    // empty without poisoning or reusing the preceding row's resolved key.
    for (key_value, other_value) in [(1, 1), (1, 2)] {
        db.create_node(
            vec![driver],
            PropMap::from([
                (key, Value::Int(key_value)),
                (other, Value::Int(other_value)),
            ]),
        )
        .unwrap();
    }
    let matched = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
        .unwrap();
    seed_online_index(db, person, key, &[(Value::Int(1), matched)]);

    let sources = [
        "MATCH (d:Driver) WITH d, d.other AS k \
         MATCH (a:Person {key: d.key}), (a {key: k}) RETURN a",
        "MATCH (d:Driver) WITH d, d.other AS k \
         MATCH (a {key: k}), (a:Person {key: d.key}) RETURN a",
    ];
    let plans: Vec<_> = sources
        .iter()
        .map(|source| physical_plan(db, &parse_statement(source).unwrap()))
        .collect();
    let canonical_source = |plan: &PhysicalParsedStatement| {
        let PhysicalStatement::Query(query) = &plan.statement else {
            panic!("expected query")
        };
        let PhysicalOp::ApplySeek { applied, .. } = seed_scan_of(query.segments.last().unwrap())
        else {
            panic!("expected ApplySeek")
        };
        let PhysicalOp::IndexSeekScan {
            seek: SeekSource::Conjuncts(atoms),
            prop_filters,
            ..
        } = &**applied
        else {
            panic!("expected correlated IndexSeekScan")
        };
        assert_eq!(
            atoms.len(),
            2,
            "both sources must be persisted on the selected key"
        );
        assert_eq!(
            prop_filters.len(),
            2,
            "both promoted equalities remain residual-safe"
        );
        format!("{atoms:?}")
    };
    assert_eq!(
        canonical_source(&plans[0]),
        canonical_source(&plans[1]),
        "source reordering must canonicalize the multi-atom seek group"
    );
    for source in sources {
        assert_eq!(
            node_ids(&run(db, source, &HashMap::new()).unwrap()),
            vec![matched.get()],
            "only the agreeing driving row may open a productive seek"
        );
    }

    owned.close().unwrap();
}

#[test]
fn correlated_bridge_stacks_two_applies_and_preserves_cross_product() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("correlated-bridge-composition").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let driver = w.intern_label("Driver").unwrap();
    let person = w.intern_label("Person").unwrap();
    let left = w.intern_propkey("left").unwrap();
    let right = w.intern_propkey("right").unwrap();
    let key = w.intern_propkey("key").unwrap();
    w.intern_reltype("R").unwrap();
    w.commit().unwrap();

    for _ in 0..2 {
        db.create_node(
            vec![driver],
            PropMap::from([(left, Value::Int(1)), (right, Value::Int(2))]),
        )
        .unwrap();
    }
    let mut entries = Vec::new();
    for _ in 0..2 {
        let node = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
            .unwrap();
        entries.push((Value::Int(1), node));
    }
    for _ in 0..3 {
        let node = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(2))]))
            .unwrap();
        entries.push((Value::Int(2), node));
    }
    seed_online_index(db, person, key, &entries);

    let source = "MATCH (d:Driver) WITH d \
                  MATCH (a:Person {key: d.left}), (b:Person {key: d.right}) \
                  CREATE (a)-[:R]->(b) RETURN a, b";
    let physical = physical_plan(db, &parse_statement(source).unwrap());
    let PhysicalStatement::Query(query) = &physical.statement else {
        panic!("expected query")
    };
    let mut op = seed_scan_of(query.segments.last().unwrap());
    let mut apply_count = 0;
    while let PhysicalOp::ApplySeek { child, .. } = op {
        apply_count += 1;
        op = child;
    }
    assert_eq!(
        apply_count, 2,
        "the bridge must be one chain of two nested applies"
    );
    assert!(matches!(op, PhysicalOp::Unit { .. }));

    let before = db.edge_count().unwrap();
    let result = run_write_and_commit(db, source).expect("correlated bridge must execute");
    assert_eq!(
        result.rows.len(),
        12,
        "2 drivers × 2 left matches × 3 right matches"
    );
    assert_eq!(db.edge_count().unwrap(), before + 12);

    let reread = run(
        db,
        "MATCH (a:Person {key: 1})-[:R]->(b:Person {key: 2}) RETURN a, b",
        &HashMap::new(),
    )
    .unwrap();
    assert_eq!(
        reread.rows.len(),
        12,
        "every duplicate pairing must be durable"
    );
    owned.close().unwrap();
}

#[test]
fn mixed_bridge_composes_statement_and_row_resolved_seeks() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("mixed-bridge-composition").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let driver = w.intern_label("Driver").unwrap();
    let person = w.intern_label("Person").unwrap();
    let left = w.intern_propkey("left").unwrap();
    let key = w.intern_propkey("key").unwrap();
    w.intern_reltype("RLit").unwrap();
    w.intern_reltype("RParam").unwrap();
    w.intern_reltype("RReverse").unwrap();
    w.commit().unwrap();

    for _ in 0..2 {
        db.create_node(vec![driver], PropMap::from([(left, Value::Int(1))]))
            .unwrap();
    }
    let mut entries = Vec::new();
    for _ in 0..2 {
        let node = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
            .unwrap();
        entries.push((Value::Int(1), node));
    }
    for _ in 0..3 {
        let node = db
            .create_node(
                vec![person],
                PropMap::from([(key, Value::Int(2)), (left, Value::Int(1))]),
            )
            .unwrap();
        entries.push((Value::Int(2), node));
    }
    seed_online_index(db, person, key, &entries);

    let same_part = "MATCH (d:Driver) WITH d \
                     MATCH (a:Person {key: d.left}), (b:Person {key: 2}) \
                     CREATE (a)-[:RLit]->(b) RETURN a, b";
    let physical = physical_plan(db, &parse_statement(same_part).unwrap());
    let PhysicalStatement::Query(query) = &physical.statement else {
        panic!("expected query")
    };
    let mut op = seed_scan_of(query.segments.last().unwrap());
    let mut apply_count = 0;
    while let PhysicalOp::ApplySeek { child, .. } = op {
        apply_count += 1;
        op = child;
    }
    assert_eq!(apply_count, 2, "both fresh components form one apply chain");
    assert!(matches!(op, PhysicalOp::Unit { .. }));

    let before = db.edge_count().unwrap();
    let result = run_write_and_commit(db, same_part).expect("mixed literal bridge must execute");
    assert_eq!(result.rows.len(), 12);
    assert_eq!(db.edge_count().unwrap(), before + 12);

    let cross_with = "MATCH (b:Person {key: $right}) WITH b, b.left AS wanted \
                      MATCH (a:Person {key: wanted}) \
                      CREATE (a)-[:RParam]->(b) RETURN a, b";
    let params = HashMap::from([("right".to_owned(), Value::Int(2))]);
    let physical = physical_plan(db, &parse_statement(cross_with).unwrap());
    let PhysicalStatement::Query(query) = &physical.statement else {
        panic!("expected query")
    };
    assert!(matches!(
        seed_scan_of(query.segments.last().unwrap()),
        PhysicalOp::ApplySeek { .. }
    ));

    let result = run_write_and_commit_with_params(db, cross_with, &params)
        .expect("mixed cross-WITH parameter bridge must execute");
    assert_eq!(result.rows.len(), 6);
    assert_eq!(db.edge_count().unwrap(), before + 18);

    let correlated_first = "MATCH (d:Driver) WITH d \
                            MATCH (a:Person {key: d.left}) WITH a \
                            MATCH (b:Person {key: $right}) \
                            CREATE (a)-[:RReverse]->(b) RETURN a, b";
    let physical = physical_plan(db, &parse_statement(correlated_first).unwrap());
    let PhysicalStatement::Query(query) = &physical.statement else {
        panic!("expected query")
    };
    assert!(matches!(
        seed_scan_of(query.segments.last().unwrap()),
        PhysicalOp::ApplySeek { child, .. } if matches!(&**child, PhysicalOp::Unit { .. })
    ));
    let result = run_write_and_commit_with_params(db, correlated_first, &params)
        .expect("a carried correlated endpoint must drive the later parameter anchor");
    assert_eq!(result.rows.len(), 12);
    assert_eq!(db.edge_count().unwrap(), before + 30);

    let persisted = run(
        db,
        "MATCH (a:Person {key: 1})-[:RReverse]->(b:Person {key: 2}) RETURN a, b",
        &HashMap::new(),
    )
    .unwrap();
    assert_eq!(persisted.rows.len(), 12);
    owned.close().unwrap();
}

/// `phase6b_gate::seek_inline_parameter`: an inline parameter equality selects an `ONLINE` index
/// seek, exactly like the equivalent literal form, and returns the correct matching node.
fn seek_inline_parameter_selects_online_index() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("seek-inline-parameter").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    w.commit().unwrap();
    let n = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(7))]))
        .unwrap();
    seed_online_index(db, person, key, &[(Value::Int(7), n)]);

    let parsed = parse_statement("MATCH (a:Person {key: $k}) RETURN a").unwrap();
    let plan = physical_plan(db, &parsed);
    let PhysicalStatement::Query(pq) = &plan.statement else {
        panic!("expected a query statement");
    };
    match seed_scan_of(&pq.segments[0]) {
        PhysicalOp::IndexSeekScan {
            key: seek_key,
            seek,
            ..
        } => {
            assert_eq!(seek_key.label, person);
            assert!(matches!(
                seek,
                SeekSource::Conjuncts(atoms)
                    if matches!(atoms.as_slice(), [SeekAtom::Eq(ValueSource::Parameter(name))] if name == "k")
            ));
        }
        other => panic!("expected an IndexSeekScan, got {other:?}"),
    }

    let mut params = HashMap::new();
    params.insert("k".to_string(), Value::Int(7));
    let rs = run_parsed(db, &parsed, &params).expect("execution ok");
    assert_eq!(node_ids(&rs), vec![n.get()]);

    owned.close().unwrap();
}

#[test]
fn inline_equality_group_folds_equal_values_and_rejects_disagreement() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("equality-group").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    w.commit().unwrap();
    let matching = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(7))]))
        .unwrap();
    let other = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(8))]))
        .unwrap();
    seed_online_index(
        db,
        person,
        key,
        &[(Value::Int(7), matching), (Value::Int(8), other)],
    );

    let parsed = parse_statement("MATCH (a:Person {key: 7}) WHERE a.key = $k RETURN a").unwrap();
    let plan = physical_plan(db, &parsed);
    let PhysicalStatement::Query(pq) = &plan.statement else {
        panic!("expected a query statement");
    };
    match seed_scan_of(&pq.segments[0]) {
        PhysicalOp::IndexSeekScan {
            seek,
            prop_filters,
            pushed_where,
            ..
        } => {
            assert!(matches!(
                seek,
                SeekSource::Conjuncts(atoms)
                    if matches!(
                        atoms.as_slice(),
                        [
                            SeekAtom::Eq(ValueSource::Literal(Value::Int(7))),
                            SeekAtom::Eq(ValueSource::Parameter(name)),
                        ] if name == "k"
                    )
            ));
            assert_eq!(
                prop_filters.len(),
                1,
                "the inline equality remains residual"
            );
            assert_eq!(
                pushed_where.len(),
                1,
                "the pushed equality remains residual"
            );
        }
        other => panic!("expected an IndexSeekScan, got {other:?}"),
    }

    let equal = HashMap::from([("k".to_string(), Value::Float(7.0))]);
    assert_eq!(
        node_ids(&run_parsed(db, &parsed, &equal).expect("equal values execute")),
        vec![matching.get()]
    );
    let different = HashMap::from([("k".to_string(), Value::Int(8))]);
    assert!(run_parsed(db, &parsed, &different)
        .expect("an equality contradiction is an empty result, not an error")
        .rows
        .is_empty());

    owned.close().unwrap();
}

#[test]
fn seek_prefix_groups_folds_and_keeps_contradictions_absorbing() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("prefix-fold").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let name = w.intern_propkey("name").unwrap();
    w.commit().unwrap();
    let alphabet = db
        .create_node(
            vec![person],
            PropMap::from([(name, Value::Str("alphabet".to_string()))]),
        )
        .unwrap();
    let alpine = db
        .create_node(
            vec![person],
            PropMap::from([(name, Value::Str("alpine".to_string()))]),
        )
        .unwrap();
    let beta = db
        .create_node(
            vec![person],
            PropMap::from([(name, Value::Str("beta".to_string()))]),
        )
        .unwrap();
    seed_online_index(
        db,
        person,
        name,
        &[
            (Value::Str("alphabet".to_string()), alphabet),
            (Value::Str("alpine".to_string()), alpine),
            (Value::Str("beta".to_string()), beta),
        ],
    );

    let parsed = parse_statement(
        "MATCH (a:Person) WHERE a.name STARTS WITH 'a' AND a.name STARTS WITH $prefix RETURN a",
    )
    .unwrap();
    let plan = physical_plan(db, &parsed);
    let PhysicalStatement::Query(pq) = &plan.statement else {
        panic!("expected a query statement");
    };
    match seed_scan_of(&pq.segments[0]) {
        PhysicalOp::IndexSeekScan {
            seek, pushed_where, ..
        } => {
            assert!(matches!(
                seek,
                SeekSource::Conjuncts(atoms)
                    if matches!(
                        atoms.as_slice(),
                        [
                            SeekAtom::Prefix(ValueSource::Literal(Value::Str(first))),
                            SeekAtom::Prefix(ValueSource::Parameter(second)),
                        ] if first == "a" && second == "prefix"
                    )
            ));
            assert_eq!(
                pushed_where.len(),
                2,
                "both prefix conjuncts remain residual"
            );
        }
        other => panic!("expected a Prefix IndexSeekScan, got {other:?}"),
    }

    let nested = HashMap::from([("prefix".to_string(), Value::Str("alph".to_string()))]);
    assert_eq!(
        node_ids(&run_parsed(db, &parsed, &nested).expect("nested prefixes execute")),
        vec![alphabet.get()]
    );
    for invalid in [Value::Null, Value::Int(1)] {
        let params = HashMap::from([("prefix".to_string(), invalid)]);
        assert!(run_parsed(db, &parsed, &params)
            .expect("wrong prefix types are empty, not errors")
            .rows
            .is_empty());
    }

    let disjoint = parse_statement(
        "MATCH (a:Person) WHERE a.name STARTS WITH 'a' AND a.name STARTS WITH 'b' RETURN a",
    )
    .unwrap();
    assert!(run_parsed(db, &disjoint, &HashMap::new())
        .expect("disjoint prefixes are empty, not errors")
        .rows
        .is_empty());

    let absorbing = parse_statement(
        "MATCH (a:Person) WHERE a.name = 'alphabet' AND a.name STARTS WITH 'a' AND a.name STARTS WITH 'b' RETURN a",
    )
    .unwrap();
    let plan_a = physical_plan(db, &absorbing);
    let plan_b = physical_plan(db, &absorbing);
    assert_eq!(render_plan(&plan_a), render_plan(&plan_b));
    let PhysicalStatement::Query(pq) = &plan_a.statement else {
        panic!("expected query");
    };
    match seed_scan_of(&pq.segments[0]) {
        PhysicalOp::IndexSeekScan {
            seek, pushed_where, ..
        } => {
            assert!(matches!(
                seek,
                SeekSource::Conjuncts(atoms)
                    if matches!(
                        atoms.as_slice(),
                        [SeekAtom::Eq(_), SeekAtom::Prefix(_), SeekAtom::Prefix(_)]
                    )
            ));
            assert_eq!(pushed_where.len(), 3);
        }
        other => panic!("expected grouped mixed-family seek, got {other:?}"),
    }
    assert!(run_parsed(db, &absorbing, &HashMap::new())
        .expect("Prefix contradiction absorbs Eq without error")
        .rows
        .is_empty());

    owned.close().unwrap();
}

/// Sub-slice 3a's own combined criterion: the inline-parameter form must return results identical
/// to the equivalent inline-literal form across matching, missing, null, non-indexable,
/// duplicate-match, and residual-label/property cases reachable through the inline placement.
#[test]
fn inline_literal_and_parameter_equality_return_identical_results() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("parity").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person");
    let person = person.unwrap();
    let employee = w.intern_label("Employee").unwrap();
    let key = w.intern_propkey("key").unwrap();
    let age = w.intern_propkey("age").unwrap();
    w.commit().unwrap();

    // -- matching: two nodes share the same indexed key value (also exercises duplicate-match). --
    let dup_a = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
        .unwrap();
    let dup_b = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
        .unwrap();

    // -- residual-label/property: an extra required label, plus an extra required property that
    // must still be checked as a residual even though `key` already selected the seek. A second
    // node shares the *same* indexed value but lacks `Employee`, so the seek itself returns both --
    // only the residual label check can tell them apart.
    let residual_node = db
        .create_node(
            vec![person, employee],
            PropMap::from([(key, Value::Int(2)), (age, Value::Int(30))]),
        )
        .unwrap();
    let person_only_node = db
        .create_node(
            vec![person],
            PropMap::from([(key, Value::Int(2)), (age, Value::Int(30))]),
        )
        .unwrap();

    // One index registration for (Person, key) carrying every entry -- registering the same
    // (label, prop) pair more than once would silently orphan earlier entries into a superseded
    // generation (see `seed_online_index`'s own doc).
    seed_online_index(
        db,
        person,
        key,
        &[
            (Value::Int(1), dup_a),
            (Value::Int(1), dup_b),
            (Value::Int(2), residual_node),
            (Value::Int(2), person_only_node),
        ],
    );

    // matching (single unique value).
    {
        let lit = run(db, "MATCH (a:Person {key: 1}) RETURN a", &HashMap::new()).expect("ok");
        let mut params = HashMap::new();
        params.insert("v".to_string(), Value::Int(1));
        let par = run(db, "MATCH (a:Person {key: $v}) RETURN a", &params).expect("ok");
        assert_eq!(
            node_ids(&lit),
            node_ids(&par),
            "matching: literal vs parameter must agree"
        );
        assert_eq!(
            node_ids(&lit),
            vec![dup_a.get(), dup_b.get()],
            "duplicate-match: both nodes"
        );
    }

    // missing (no stored value equals it).
    {
        let lit = run(db, "MATCH (a:Person {key: 999}) RETURN a", &HashMap::new()).expect("ok");
        let mut params = HashMap::new();
        params.insert("v".to_string(), Value::Int(999));
        let par = run(db, "MATCH (a:Person {key: $v}) RETURN a", &params).expect("ok");
        assert!(
            lit.rows.is_empty() && par.rows.is_empty(),
            "missing: both must be empty"
        );
    }

    // null.
    {
        let lit = run(db, "MATCH (a:Person {key: null}) RETURN a", &HashMap::new()).expect("ok");
        let mut params = HashMap::new();
        params.insert("v".to_string(), Value::Null);
        let par = run(db, "MATCH (a:Person {key: $v}) RETURN a", &params).expect("ok");
        assert!(
            lit.rows.is_empty() && par.rows.is_empty(),
            "null: both must be empty, never erroring"
        );
    }

    // non-indexable (Value::Bytes has no Cypher literal syntax at all -- constructed directly via
    // the public AST, per this file's own `set_first_inline_prop_literal` doc).
    {
        let mut lit_parsed = parse_statement("MATCH (a:Person {key: 1}) RETURN a").unwrap();
        set_first_inline_prop_literal(&mut lit_parsed, Value::Bytes(vec![9, 9, 9]));
        let lit = run_parsed(db, &lit_parsed, &HashMap::new()).expect("ok");

        let mut params = HashMap::new();
        params.insert("v".to_string(), Value::Bytes(vec![9, 9, 9]));
        let par = run(db, "MATCH (a:Person {key: $v}) RETURN a", &params).expect("ok");
        assert!(
            lit.rows.is_empty() && par.rows.is_empty(),
            "non-indexable: both must be a correct empty candidate set, never an execution error"
        );
    }

    // residual-label/property: the indexed key alone would match `residual_node`, but every other
    // required label/property must still be checked as a residual.
    {
        let lit = run(
            db,
            "MATCH (a:Person:Employee {key: 2, age: 30}) RETURN a",
            &HashMap::new(),
        )
        .expect("ok");
        let mut params = HashMap::new();
        params.insert("v".to_string(), Value::Int(2));
        let par = run(
            db,
            "MATCH (a:Person:Employee {key: $v, age: 30}) RETURN a",
            &params,
        )
        .expect("ok");
        assert_eq!(node_ids(&lit), node_ids(&par));
        assert_eq!(
            node_ids(&lit),
            vec![residual_node.get()],
            "the seek returns both key=2 candidates, but `person_only_node` (no Employee label) \
             must be excluded by the residual label check in both forms -- proving the residual \
             check is genuinely still enforced, not merely present-but-vacuous because only one \
             candidate ever reached it"
        );

        // Changing the residual `age` to a non-matching value must exclude the node in both forms,
        // proving the residual check is genuinely still enforced after the seek.
        let lit_wrong_age = run(
            db,
            "MATCH (a:Person:Employee {key: 2, age: 31}) RETURN a",
            &HashMap::new(),
        )
        .expect("ok");
        let mut params_wrong = HashMap::new();
        params_wrong.insert("v".to_string(), Value::Int(2));
        let par_wrong_age = run(
            db,
            "MATCH (a:Person:Employee {key: $v, age: 31}) RETURN a",
            &params_wrong,
        )
        .expect("ok");
        assert!(lit_wrong_age.rows.is_empty() && par_wrong_age.rows.is_empty());
    }

    owned.close().unwrap();
}

mod phase6b_prop {
    use super::*;

    #[test]
    fn seek_form_parity() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("seek-form-parity").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let key = w.intern_propkey("key").unwrap();
        w.commit().unwrap();

        let first = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
            .unwrap();
        let duplicate = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
            .unwrap();
        let second = db
            .create_node(
                vec![person],
                PropMap::from([(key, Value::Str("two".into()))]),
            )
            .unwrap();
        seed_online_index(
            db,
            person,
            key,
            &[
                (Value::Int(1), first),
                (Value::Int(1), duplicate),
                (Value::Str("two".into()), second),
            ],
        );

        let probes = [
            Value::Int(1),
            Value::Str("two".into()),
            Value::Int(999),
            Value::Null,
            Value::Bytes(vec![9, 9]),
            Value::List(vec![Value::Int(1)]),
            Value::Map(BTreeMap::from([("missing".into(), Value::Int(1))])),
        ];
        for value in probes {
            let mut literal =
                parse_statement("MATCH (a:Person {key: 0}) RETURN a").expect("literal fixture");
            set_first_inline_prop_literal(&mut literal, value.clone());
            let literal_rows = node_ids(
                &run_parsed(db, &literal, &HashMap::new()).expect("literal form must execute"),
            );

            let params = HashMap::from([("v".to_owned(), value.clone())]);
            let parameter_rows = node_ids(
                &run(db, "MATCH (a:Person {key: $v}) RETURN a", &params)
                    .expect("parameter form must execute"),
            );
            let correlated_rows = node_ids(
                &run(
                    db,
                    "WITH $v AS k MATCH (a:Person {key: k}) RETURN a",
                    &params,
                )
                .expect("correlated form must execute"),
            );

            assert_eq!(literal_rows, parameter_rows, "parameter probe {value:?}");
            assert_eq!(literal_rows, correlated_rows, "correlated probe {value:?}");
        }

        owned.close().unwrap();
    }
}

mod phase6b_gate_pass4 {
    use super::*;

    type NodeShape = (usize, String, Vec<PlanArg>, usize);

    fn scopes(db: &Database, parsed: &grax_query::ParsedStatement) -> Vec<BTreeMap<String, Slot>> {
        let catalog = db.catalog().unwrap();
        let bound = bind_statement(parsed, &catalog).expect("must bind");
        let BoundStatement::Query(query) = bound.statement else {
            panic!("expected query")
        };
        query
            .segments
            .into_iter()
            .map(|segment| segment.scope)
            .collect()
    }

    fn flatten_plan(node: &PlanNode, out: &mut Vec<NodeShape>) {
        out.push((
            node.id,
            node.name.clone(),
            node.args.clone(),
            node.children.len(),
        ));
        for child in &node.children {
            flatten_plan(child, out);
        }
    }

    fn flatten_profile(node: &ProfiledNode, out: &mut Vec<NodeShape>) {
        out.push((
            node.id,
            node.name.clone(),
            node.args.clone(),
            node.children.len(),
        ));
        for child in &node.children {
            flatten_profile(child, out);
        }
    }

    pub(super) fn assert_zip(explain: &[PlanNode], profile: &[ProfiledNode]) {
        let mut explain_shape = Vec::new();
        for node in explain {
            flatten_plan(node, &mut explain_shape);
        }
        let mut profile_shape = Vec::new();
        for node in profile {
            flatten_profile(node, &mut profile_shape);
        }
        assert_eq!(explain_shape, profile_shape);
        assert!(explain_shape
            .iter()
            .all(|(_, name, _, children)| { name != "ApplySeek" || *children == 1 }));
        assert!(explain_shape
            .iter()
            .all(|(_, name, _, _)| name != "ApplyUnwind"));
    }

    fn assert_apply_work(node: &ProfiledNode) {
        if node.name == "ApplySeek" {
            assert!(node.rows > 0, "productive ApplySeek must report rows");
            assert!(node.work > 0, "ApplySeek must own candidate/residual work");
        }
        for child in &node.children {
            assert_apply_work(child);
        }
    }

    pub(super) fn run_plan_family_explain_profile_zip() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("plan-family-zip").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        {
            let w = db.begin_write().unwrap();
            let person = w.intern_label("Person").unwrap();
            let key = w.intern_propkey("key").unwrap();
            w.intern_reltype("R").unwrap();
            w.commit().unwrap();
            let left = db
                .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
                .unwrap();
            let right = db
                .create_node(vec![person], PropMap::from([(key, Value::Int(2))]))
                .unwrap();
            seed_online_index(
                db,
                person,
                key,
                &[(Value::Int(1), left), (Value::Int(2), right)],
            );

            let r23_src = "WITH 1 AS wanted MATCH (a:Person {key: wanted}) RETURN a";
            let r23_parsed = parse_statement(r23_src).unwrap();
            let r23_physical = physical_plan(db, &r23_parsed);
            let r23_explain = render_plan(&r23_physical);
            let r23_scopes = scopes(db, &r23_parsed);
            let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
            let catalog = db.catalog().unwrap();
            let r23 = execute_profile(
                &r23_physical,
                &r23_scopes,
                &topo,
                &catalog,
                &HashMap::new(),
                db.database_id(),
                &MemoryGovernor::new(1 << 20),
                Caps::default(),
            );
            let ProfileOutcome::Complete { plan: r23_plan, .. } = r23 else {
                panic!("R23 PROFILE must complete")
            };
            assert_zip(&r23_explain.segments, &r23_plan.segments);
            for node in &r23_plan.segments {
                assert_apply_work(node);
            }

            let r26_src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) \
                       CREATE (a)-[:R]->(b) RETURN a, b";
            let r26_parsed = parse_statement(r26_src).unwrap();
            let write = db.begin_write().unwrap();
            let r26_physical = physical_plan_over(db, &write.local_read(), &r26_parsed);
            let r26_explain = render_plan(&r26_physical);
            let r26_scopes = scopes(db, &r26_parsed);
            let r26 = execute_profile_and_commit(
                &r26_physical,
                &r26_scopes,
                write,
                &HashMap::new(),
                db.database_id(),
                &MemoryGovernor::new(1 << 20),
                Caps::default(),
            );
            let ProfileOutcome::Complete { plan: r26_plan, .. } = r26 else {
                panic!("R26 PROFILE must complete")
            };
            assert_zip(&r26_explain.segments, &r26_plan.segments);
            for node in &r26_plan.segments {
                assert_apply_work(node);
            }
            assert_eq!(db.edge_count().unwrap(), 1);
        }
        owned.close().unwrap();
    }
}

/// Core-P6B sub-slice 3a, Story 2 regression: `collect_params_op` must still discover a parameter
/// used inside a *promoted* inline equality through the unchanged residual `prop_filters` route
/// (`crate::physical::collect_scan_filters` retains the originating expression unconditionally,
/// regardless of promotion) -- proven black-box via `ExecError::UnknownParameter`, which
/// `compile_query`'s pre-flight check raises for *every* referenced-but-unbound name before any
/// operator compiles.
#[test]
fn unknown_parameter_is_detected_for_a_promoted_inline_equality() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("unknown-param").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    w.commit().unwrap();
    let n = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
        .unwrap();
    seed_online_index(db, person, key, &[(Value::Int(1), n)]);

    // The promoted equality's own parameter ($k) is missing.
    let err = run(db, "MATCH (a:Person {key: $k}) RETURN a", &HashMap::new())
        .expect_err("must fail before any operator compiles");
    assert!(matches!(err, ExecError::UnknownParameter(name) if name == "k"));

    // $k is bound, but an unrelated second parameter referenced elsewhere in the same statement is
    // not -- proves the residual-list walk finds names beyond the one promoted into the seek too.
    let mut params = HashMap::new();
    params.insert("k".to_string(), Value::Int(1));
    let err = run(
        db,
        "MATCH (a:Person {key: $k}) WHERE a.key <> $other RETURN a",
        &params,
    )
    .expect_err("must fail: $other is never bound");
    assert!(matches!(err, ExecError::UnknownParameter(name) if name == "other"));

    owned.close().unwrap();
}

/// `phase6b_gate::seek_pushed_where`: a pushed-`WHERE` literal or parameter equality, in either
/// operand order (`n.key = value` / `value = n.key`), selects an `ONLINE` index seek exactly like
/// the equivalent inline form, after snapshot-faithful property-name resolution (the property name
/// is resolved via the same `RefCatalog`-backed snapshot `physical_plan` plans against).
fn seek_pushed_where_selects_online_index() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("seek-pushed-where").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    w.commit().unwrap();
    let n = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(7))]))
        .unwrap();
    seed_online_index(db, person, key, &[(Value::Int(7), n)]);

    // property-on-the-left, literal.
    {
        let parsed = parse_statement("MATCH (a:Person) WHERE a.key = 7 RETURN a").unwrap();
        let plan = physical_plan(db, &parsed);
        let PhysicalStatement::Query(pq) = &plan.statement else {
            panic!("expected a query statement");
        };
        match seed_scan_of(&pq.segments[0]) {
            PhysicalOp::IndexSeekScan {
                key: seek_key,
                seek,
                ..
            } => {
                assert_eq!(seek_key.label, person);
                assert!(matches!(
                    seek,
                    SeekSource::Conjuncts(atoms)
                        if matches!(atoms.as_slice(), [SeekAtom::Eq(ValueSource::Literal(Value::Int(7)))])
                ));
            }
            other => panic!("expected an IndexSeekScan, got {other:?}"),
        }
        let rs = run_parsed(db, &parsed, &HashMap::new()).expect("execution ok");
        assert_eq!(node_ids(&rs), vec![n.get()]);
    }

    // property-on-the-right, literal (the reversed operand order).
    {
        let parsed = parse_statement("MATCH (a:Person) WHERE 7 = a.key RETURN a").unwrap();
        let plan = physical_plan(db, &parsed);
        let PhysicalStatement::Query(pq) = &plan.statement else {
            panic!("expected a query statement");
        };
        match seed_scan_of(&pq.segments[0]) {
            PhysicalOp::IndexSeekScan { key: seek_key, .. } => {
                assert_eq!(seek_key.label, person);
            }
            other => panic!("expected an IndexSeekScan, got {other:?}"),
        }
        let rs = run_parsed(db, &parsed, &HashMap::new()).expect("execution ok");
        assert_eq!(node_ids(&rs), vec![n.get()]);
    }

    // property-on-the-left, parameter.
    {
        let parsed = parse_statement("MATCH (a:Person) WHERE a.key = $k RETURN a").unwrap();
        let plan = physical_plan(db, &parsed);
        let PhysicalStatement::Query(pq) = &plan.statement else {
            panic!("expected a query statement");
        };
        match seed_scan_of(&pq.segments[0]) {
            PhysicalOp::IndexSeekScan {
                key: seek_key,
                seek,
                ..
            } => {
                assert_eq!(seek_key.label, person);
                assert!(matches!(
                    seek,
                    SeekSource::Conjuncts(atoms)
                        if matches!(atoms.as_slice(), [SeekAtom::Eq(ValueSource::Parameter(name))] if name == "k")
                ));
            }
            other => panic!("expected an IndexSeekScan, got {other:?}"),
        }
        let mut params = HashMap::new();
        params.insert("k".to_string(), Value::Int(7));
        let rs = run_parsed(db, &parsed, &params).expect("execution ok");
        assert_eq!(node_ids(&rs), vec![n.get()]);
    }

    // property-on-the-right, parameter (the reversed operand order).
    {
        let parsed = parse_statement("MATCH (a:Person) WHERE $k = a.key RETURN a").unwrap();
        let plan = physical_plan(db, &parsed);
        let PhysicalStatement::Query(pq) = &plan.statement else {
            panic!("expected a query statement");
        };
        match seed_scan_of(&pq.segments[0]) {
            PhysicalOp::IndexSeekScan { key: seek_key, .. } => {
                assert_eq!(seek_key.label, person);
            }
            other => panic!("expected an IndexSeekScan, got {other:?}"),
        }
        let mut params = HashMap::new();
        params.insert("k".to_string(), Value::Int(7));
        let rs = run_parsed(db, &parsed, &params).expect("execution ok");
        assert_eq!(node_ids(&rs), vec![n.get()]);
    }

    owned.close().unwrap();
}

/// Sub-slice 3a's own combined criterion, pushed-placement half: the pushed-parameter form must
/// return results identical to the equivalent pushed-literal form across matching, missing, null,
/// non-indexable, duplicate-match, and residual-label/property cases reachable through the pushed
/// placement -- mirrors `inline_literal_and_parameter_equality_return_identical_results` exactly,
/// with every inline `{key: ...}` map rewritten to a pushed `WHERE a.key = ...` conjunct.
#[test]
fn pushed_literal_and_parameter_equality_return_identical_results() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("pushed-parity").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person");
    let person = person.unwrap();
    let employee = w.intern_label("Employee").unwrap();
    let key = w.intern_propkey("key").unwrap();
    let age = w.intern_propkey("age").unwrap();
    w.commit().unwrap();

    // -- matching: two nodes share the same indexed key value (also exercises duplicate-match). --
    let dup_a = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
        .unwrap();
    let dup_b = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
        .unwrap();

    // -- residual-label/property: an extra required label, plus an extra required property that
    // must still be checked as a residual even though `key` already selected the seek.
    let residual_node = db
        .create_node(
            vec![person, employee],
            PropMap::from([(key, Value::Int(2)), (age, Value::Int(30))]),
        )
        .unwrap();
    let person_only_node = db
        .create_node(
            vec![person],
            PropMap::from([(key, Value::Int(2)), (age, Value::Int(30))]),
        )
        .unwrap();

    seed_online_index(
        db,
        person,
        key,
        &[
            (Value::Int(1), dup_a),
            (Value::Int(1), dup_b),
            (Value::Int(2), residual_node),
            (Value::Int(2), person_only_node),
        ],
    );

    // matching (single unique value).
    {
        let lit = run(
            db,
            "MATCH (a:Person) WHERE a.key = 1 RETURN a",
            &HashMap::new(),
        )
        .expect("ok");
        let mut params = HashMap::new();
        params.insert("v".to_string(), Value::Int(1));
        let par = run(db, "MATCH (a:Person) WHERE a.key = $v RETURN a", &params).expect("ok");
        assert_eq!(
            node_ids(&lit),
            node_ids(&par),
            "matching: literal vs parameter must agree"
        );
        assert_eq!(
            node_ids(&lit),
            vec![dup_a.get(), dup_b.get()],
            "duplicate-match: both nodes"
        );
    }

    // missing (no stored value equals it).
    {
        let lit = run(
            db,
            "MATCH (a:Person) WHERE a.key = 999 RETURN a",
            &HashMap::new(),
        )
        .expect("ok");
        let mut params = HashMap::new();
        params.insert("v".to_string(), Value::Int(999));
        let par = run(db, "MATCH (a:Person) WHERE a.key = $v RETURN a", &params).expect("ok");
        assert!(
            lit.rows.is_empty() && par.rows.is_empty(),
            "missing: both must be empty"
        );
    }

    // null.
    {
        let lit = run(
            db,
            "MATCH (a:Person) WHERE a.key = null RETURN a",
            &HashMap::new(),
        )
        .expect("ok");
        let mut params = HashMap::new();
        params.insert("v".to_string(), Value::Null);
        let par = run(db, "MATCH (a:Person) WHERE a.key = $v RETURN a", &params).expect("ok");
        assert!(
            lit.rows.is_empty() && par.rows.is_empty(),
            "null: both must be empty, never erroring"
        );
    }

    // non-indexable (Value::Bytes has no Cypher literal syntax at all -- constructed directly via
    // the public AST, mirroring the inline parity test's own approach but rewriting the located
    // inline map literal into the pushed `WHERE`'s own right-hand-side literal).
    {
        let mut lit_parsed = parse_statement("MATCH (a:Person) WHERE a.key = 1 RETURN a").unwrap();
        let grax_query::Statement::Query(q) = &mut lit_parsed.statement else {
            panic!("expected a Query statement");
        };
        let where_expr = q
            .matches
            .first_mut()
            .expect("fixture must have a MATCH")
            .where_clause
            .as_mut()
            .expect("fixture must have a WHERE");
        let ExprKind::Binary { rhs, .. } = &mut where_expr.kind else {
            panic!("expected a Binary WHERE expression");
        };
        rhs.kind = ExprKind::Literal(Value::Bytes(vec![9, 9, 9]));
        let lit = run_parsed(db, &lit_parsed, &HashMap::new()).expect("ok");

        let mut params = HashMap::new();
        params.insert("v".to_string(), Value::Bytes(vec![9, 9, 9]));
        let par = run(db, "MATCH (a:Person) WHERE a.key = $v RETURN a", &params).expect("ok");
        assert!(
            lit.rows.is_empty() && par.rows.is_empty(),
            "non-indexable: both must be a correct empty candidate set, never an execution error"
        );
    }

    // residual-label/property: the indexed key alone would match `residual_node`, but every other
    // required label/property must still be checked as a residual.
    {
        let lit = run(
            db,
            "MATCH (a:Person:Employee) WHERE a.key = 2 AND a.age = 30 RETURN a",
            &HashMap::new(),
        )
        .expect("ok");
        let mut params = HashMap::new();
        params.insert("v".to_string(), Value::Int(2));
        let par = run(
            db,
            "MATCH (a:Person:Employee) WHERE a.key = $v AND a.age = 30 RETURN a",
            &params,
        )
        .expect("ok");
        assert_eq!(node_ids(&lit), node_ids(&par));
        assert_eq!(
            node_ids(&lit),
            vec![residual_node.get()],
            "the seek returns both key=2 candidates, but `person_only_node` (no Employee label) \
             must be excluded by the residual label check in both forms"
        );

        let lit_wrong_age = run(
            db,
            "MATCH (a:Person:Employee) WHERE a.key = 2 AND a.age = 31 RETURN a",
            &HashMap::new(),
        )
        .expect("ok");
        let mut params_wrong = HashMap::new();
        params_wrong.insert("v".to_string(), Value::Int(2));
        let par_wrong_age = run(
            db,
            "MATCH (a:Person:Employee) WHERE a.key = $v AND a.age = 31 RETURN a",
            &params_wrong,
        )
        .expect("ok");
        assert!(lit_wrong_age.rows.is_empty() && par_wrong_age.rows.is_empty());
    }

    owned.close().unwrap();
}

/// `phase6b_gate::seek_pushed_where`: a pushed equality over a property name never interned in the
/// catalog is simply "no candidate" (falls back to a `LabelScan`), never an error -- and the
/// residual `WHERE` correctly finds no match (no node has ever had that property), proving the
/// unknown-name case all the way through execution, not just at the seek-candidate level (already
/// covered by `optimize.rs`'s own `pushed_equality_over_an_unknown_property_is_no_candidate_not_an_error`
/// unit test).
#[test]
fn pushed_equality_over_an_unknown_property_returns_no_matches_not_an_error() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("unknown-pushed-property").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    w.commit().unwrap();
    let n1 = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
        .unwrap();
    let n2 = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(2))]))
        .unwrap();
    seed_online_index(db, person, key, &[(Value::Int(1), n1), (Value::Int(2), n2)]);

    let parsed = parse_statement("MATCH (a:Person) WHERE a.ghost = 1 RETURN a").unwrap();
    let plan = physical_plan(db, &parsed);
    let PhysicalStatement::Query(pq) = &plan.statement else {
        panic!("expected a query statement");
    };
    if let PhysicalOp::IndexSeekScan { .. } = seed_scan_of(&pq.segments[0]) {
        panic!("an unknown pushed property must never select an index seek")
    }

    let rs = run_parsed(db, &parsed, &HashMap::new()).expect("must not error");
    assert!(
        rs.rows.is_empty(),
        "a property no node has ever had must match nothing, over a real, non-empty label"
    );

    owned.close().unwrap();
}

/// `phase6b_gate::seek_pushed_where`: a pushed equality over a `Building` (not yet `Online`) index
/// falls back to a full scan, never an `IndexSeekScan` (ADR-060: only `Online` is planner-visible) --
/// and execution still returns the correct result via the residual filter.
#[test]
fn pushed_equality_over_a_building_index_falls_back_to_a_full_scan() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("building-index-pushed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    w.commit().unwrap();
    let n1 = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(7))]))
        .unwrap();
    let n2 = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(9))]))
        .unwrap();
    seed_building_index(db, person, key, &[(Value::Int(7), n1), (Value::Int(9), n2)]);

    let parsed = parse_statement("MATCH (a:Person) WHERE a.key = 7 RETURN a").unwrap();
    let plan = physical_plan(db, &parsed);
    let PhysicalStatement::Query(pq) = &plan.statement else {
        panic!("expected a query statement");
    };
    if let PhysicalOp::IndexSeekScan { .. } = seed_scan_of(&pq.segments[0]) {
        panic!("a Building (not yet Online) index must never be offered as a seek source")
    }

    let rs = run_parsed(db, &parsed, &HashMap::new()).expect("execution ok");
    assert_eq!(node_ids(&rs), vec![n1.get()]);

    owned.close().unwrap();
}

/// A test-only `Catalog` double that always fails, mirroring `optimize.rs`'s own same-purpose
/// `FailingCatalog` unit-test double, but exercised here through the **public**
/// `select_seed_and_order` entry point over a real, fully-assembled pipeline -- proving the
/// propagation survives every intervening layer (`compute_order`, `seed_rank`, `seek_candidate`),
/// not merely the one function that directly calls `Catalog::propkey_id`.
struct FailingCatalog;

impl Catalog for FailingCatalog {
    fn label_id(&self, _name: &str) -> Result<Option<LabelId>, StorageError> {
        unimplemented!()
    }
    fn label_name(&self, _id: LabelId) -> Result<Option<String>, StorageError> {
        unimplemented!()
    }
    fn reltype_id(&self, _name: &str) -> Result<Option<grax_core::RelTypeId>, StorageError> {
        unimplemented!()
    }
    fn reltype_name(&self, _id: grax_core::RelTypeId) -> Result<Option<String>, StorageError> {
        unimplemented!()
    }
    fn propkey_id(&self, _name: &str) -> Result<Option<PropKeyId>, StorageError> {
        Err(StorageError::Corrupt("fake catalog failure".to_string()))
    }
    fn propkey_name(&self, _id: PropKeyId) -> Result<Option<String>, StorageError> {
        unimplemented!()
    }
}

#[test]
fn catalog_failure_during_pushed_equality_resolution_propagates_through_select_seed_and_order() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("catalog-failure-pushed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    w.commit().unwrap();
    let n = db
        .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
        .unwrap();
    seed_online_index(db, person, key, &[(Value::Int(1), n)]);

    let parsed = parse_statement("MATCH (a:Person) WHERE a.key = 1 RETURN a").unwrap();
    let real_catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &real_catalog).expect("must bind");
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
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let err = select_seed_and_order(pushed, &carried, &stats, &FailingCatalog, &index)
        .expect_err("a genuine catalog failure must propagate through select_seed_and_order");
    assert!(matches!(err, StorageError::Corrupt(_)));

    drop(err);
    drop(view);
    drop(real_catalog);
    owned.close().unwrap();
}

/// `phase6b_gate::seek_pushed_where`: pushed-equality property-name resolution sees a write
/// transaction's own uncommitted label/property/index/node -- mirroring
/// `grax::db::assemble_write_plan`'s own `write.catalog()` + `write.local_read()` production pattern
/// (read-your-own-writes, ADR-065) -- rather than requiring a prior commit.
#[test]
fn pushed_equality_resolves_against_a_write_transactions_own_uncommitted_view() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("write-view-pushed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    let n = w
        .create_node(vec![person], PropMap::from([(key, Value::Int(5))]))
        .unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(person, key, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    let enc = grax_storage::order_key::encode(&Value::Int(5)).unwrap();
    w.prop_index_insert(index_id, generation, &enc, n).unwrap();

    // Plan and assert plan *shape* before committing -- everything above (label, propkey, node,
    // index) exists only inside this uncommitted write transaction's own view. Execution and its
    // result-set assertion happen only afterward, through a plain `run()`, once committed.
    let parsed = parse_statement("MATCH (a:Person) WHERE a.key = 5 RETURN a").unwrap();
    let catalog = w.catalog();
    let bound = bind_statement(&parsed, &catalog).expect("must bind against the write's own view");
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
    let plan_view = w.local_read();
    let stats = StoreGraphStats::new(&plan_view);
    let index = PropIndex::new(&plan_view);
    let seeded = select_seed_and_order(pushed, &carried, &stats, &catalog, &index)
        .expect("planning against the write's own view must not fail");
    let physical = lower_physical(seeded, &index);

    let PhysicalStatement::Query(pq) = &physical.statement else {
        panic!("expected a query statement");
    };
    match seed_scan_of(&pq.segments[0]) {
        PhysicalOp::IndexSeekScan { key: seek_key, .. } => {
            assert_eq!(seek_key.label, person);
        }
        other => panic!("expected an IndexSeekScan, got {other:?}"),
    }

    w.commit().unwrap();
    let rs = run(
        db,
        "MATCH (a:Person) WHERE a.key = 5 RETURN a",
        &HashMap::new(),
    )
    .expect("execution ok, now committed");
    assert_eq!(node_ids(&rs), vec![n.get()]);

    owned.close().unwrap();
}

/// A test-only `Catalog` wrapper that delegates every method to a real `RefCatalog` except one
/// specific property name, which it always reports as unknown -- simulating "this name is not
/// resolvable from this catalog's perspective" directly, rather than through a real storage
/// arrangement (contrast the raw-`PropKeyId` fixture
/// `pushed_equality_is_snapshot_faithful_a_stale_view_does_not_see_a_later_interned_name` below
/// uses to construct a genuinely stale name/data split). Proves catalog resolution is genuinely
/// load-bearing for the *whole* pushed-equality pipeline -- both the seek-candidate decision and
/// the residual property-read at execution time -- not a formality a scan could bypass by reading
/// a node's raw stored properties regardless of what the catalog says about the name.
struct HidingCatalog<'a> {
    inner: &'a dyn Catalog,
    hidden_name: &'a str,
}

impl Catalog for HidingCatalog<'_> {
    fn label_id(&self, name: &str) -> Result<Option<LabelId>, StorageError> {
        self.inner.label_id(name)
    }
    fn label_name(&self, id: LabelId) -> Result<Option<String>, StorageError> {
        self.inner.label_name(id)
    }
    fn reltype_id(&self, name: &str) -> Result<Option<grax_core::RelTypeId>, StorageError> {
        self.inner.reltype_id(name)
    }
    fn reltype_name(&self, id: grax_core::RelTypeId) -> Result<Option<String>, StorageError> {
        self.inner.reltype_name(id)
    }
    fn propkey_id(&self, name: &str) -> Result<Option<PropKeyId>, StorageError> {
        if name == self.hidden_name {
            return Ok(None);
        }
        self.inner.propkey_id(name)
    }
    fn propkey_name(&self, id: PropKeyId) -> Result<Option<String>, StorageError> {
        self.inner.propkey_name(id)
    }
}

/// `phase6b_gate::seek_pushed_where`: hiding a pushed conjunct's property name from the catalog
/// blocks the index seek *and* the residual check, even though the node genuinely has the matching
/// value stored and a genuinely `Online` index exists for it -- proving property-name resolution is
/// consulted on both paths, not silently bypassable by reading storage directly. The identical query,
/// planned and executed against the real (unhidden) catalog, finds the node. Both runs share one
/// read product/topology product (catalog, stats, index, and execution all read through it), so the
/// `Catalog` implementation is the only varying input between the two assertions.
#[test]
fn pushed_equality_hiding_the_property_name_blocks_both_seek_and_residual() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("hiding-catalog-pushed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    {
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let key = w.intern_propkey("key").unwrap();
        w.commit().unwrap();
        let n = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(3))]))
            .unwrap();
        seed_online_index(db, person, key, &[(Value::Int(3), n)]);

        let parsed = parse_statement("MATCH (a:Person) WHERE a.key = 3 RETURN a").unwrap();

        let view = db.snapshot_read().unwrap();
        let topo = StoreProductTopology::new(view);
        let view = topo.read();
        let gov = MemoryGovernor::new(1 << 20);

        // -- hidden run: "key" is reported as unknown. --
        let base_catalog = RefCatalog::new(view);
        let hiding_catalog = HidingCatalog {
            inner: &base_catalog,
            hidden_name: "key",
        };
        let bound = bind_statement(&parsed, &hiding_catalog)
            .expect("binding only needs \"Person\" to resolve");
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
        let stats = StoreGraphStats::new(view);
        let index = PropIndex::new(view);
        let seeded = select_seed_and_order(pushed, &carried, &stats, &hiding_catalog, &index)
            .expect("plan ok");
        let physical = lower_physical(seeded, &index);

        let PhysicalStatement::Query(pq) = &physical.statement else {
            panic!("expected a query statement");
        };
        if let PhysicalOp::IndexSeekScan { .. } = seed_scan_of(&pq.segments[0]) {
            panic!("a hidden property name must never select an index seek");
        }

        let hidden_result = execute(
            &physical,
            &scopes,
            &topo,
            &hiding_catalog,
            &HashMap::new(),
            db.database_id(),
            &gov,
            Caps::default(),
        )
        .expect("must not error, just find nothing");
        assert!(
            hidden_result.rows.is_empty(),
            "hiding the property name must block the residual check too, even though the node \
         genuinely has key=3 stored and an Online index exists for it"
        );

        // -- real run: the identical query, planned and executed against the same view/topology, but
        // through the real (unhidden) catalog -- the catalog is the only thing that changed. --
        let real_catalog = RefCatalog::new(view);
        let bound2 = bind_statement(&parsed, &real_catalog).expect("must bind");
        let logical2 = lower_statement(&bound2);
        let (scopes2, carried2): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
            match &bound2.statement {
                BoundStatement::Query(q) => q
                    .segments
                    .iter()
                    .map(|s| (s.scope.clone(), s.carried.clone()))
                    .unzip(),
                _ => (Vec::new(), Vec::new()),
            };
        let pushed2 = push_down_filters(logical2, &scopes2);
        let seeded2 = select_seed_and_order(pushed2, &carried2, &stats, &real_catalog, &index)
            .expect("plan ok");
        let physical2 = lower_physical(seeded2, &index);
        let real_result = execute(
            &physical2,
            &scopes2,
            &topo,
            &real_catalog,
            &HashMap::new(),
            db.database_id(),
            &gov,
            Caps::default(),
        )
        .expect("execution ok");
        assert_eq!(node_ids(&real_result), vec![n.get()]);
    }
    owned.close().unwrap();
}

/// `phase6b_gate::seek_pushed_where`: pushed-equality property-name resolution is genuinely
/// snapshot-faithful -- a `SnapshotRead` captured before `"key"` was ever interned must resolve nothing
/// for it (no seek, no result), even though the underlying node and its `Online` index, stored
/// directly under the raw `PropKeyId` that name will eventually get, already genuinely exist in that
/// same snapshot. A fresh view, taken after separately interning `"key"`, finds the node. Unlike
/// `HidingCatalog` above (which isolates the *catalog-lookup* dimension via a test double), this test
/// isolates the *read-view* dimension using only real storage.
#[test]
fn pushed_equality_is_snapshot_faithful_a_stale_view_does_not_see_a_later_interned_name() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("stale-name-pushed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    // The very first `PropKeyId` ever allocated in a fresh database is deterministically `0`
    // (`alloc_u32`'s own `cur.unwrap_or(0)` seed, matching this project's locked "monotonically
    // increasing, no reuse" ID design). Using it directly -- bypassing `intern_propkey` -- to create
    // the node and its index decouples "the underlying data already exists" from "the name->id
    // dictionary mapping already exists," which `intern_propkey`'s atomic name+ID coupling makes
    // otherwise impossible to construct through the public API.
    let key = grax_core::PropKeyId(0);
    let n = w
        .create_node(vec![person], PropMap::from([(key, Value::Int(3))]))
        .unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(person, key, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    let enc = grax_storage::order_key::encode(&Value::Int(3)).unwrap();
    w.prop_index_insert(index_id, generation, &enc, n).unwrap();
    w.commit().unwrap();

    // The node and its Online index both genuinely exist now, but "key" has never been interned.
    let stale_view = db.snapshot_read().unwrap();

    let w2 = db.begin_write().unwrap();
    let interned_key = w2.intern_propkey("key").unwrap();
    assert_eq!(
        interned_key, key,
        "the prediction that \"key\" gets PropKeyId(0) must hold"
    );
    w2.commit().unwrap();

    let parsed = parse_statement("MATCH (a:Person) WHERE a.key = 3 RETURN a").unwrap();

    // Plan and execute entirely through the stale view (catalog, stats, index, and topology all
    // share it, via `run_parsed_over`) -- the property genuinely exists in storage under
    // `PropKeyId(0)`, but this snapshot predates "key"'s own name->id interning, so a genuinely
    // snapshot-faithful catalog must resolve nothing for it.
    let stale_result = run_parsed_over(db, stale_view, &parsed, &HashMap::new())
        .expect("a stale view must plan and execute without error, just find nothing");
    assert!(
        stale_result.rows.is_empty(),
        "a view taken before \"key\" was interned must not resolve it, even though the \
         underlying node/index data already exists in that same snapshot"
    );

    let fresh_result = run(
        db,
        "MATCH (a:Person) WHERE a.key = 3 RETURN a",
        &HashMap::new(),
    )
    .expect("a fresh view must see the interned name and find the node");
    assert_eq!(node_ids(&fresh_result), vec![n.get()]);

    owned.close().unwrap();
}

mod phase6b_3d_pass2 {
    use super::*;

    type FrozenPlan = (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>);

    fn frozen_plan(db: &Database, src: &str) -> FrozenPlan {
        let parsed = parse_statement(src).expect("must parse");
        let view = db.snapshot_read().unwrap();
        let catalog = RefCatalog::new(&view);
        let bound = bind_statement(&parsed, &catalog).expect("must bind");
        let scopes = match &bound.statement {
            BoundStatement::Query(query) => query
                .segments
                .iter()
                .map(|segment| segment.scope.clone())
                .collect(),
            _ => panic!("expected query"),
        };
        (physical_plan_over(db, &view, &parsed), scopes)
    }

    fn execute_over(
        db: &Database,
        view: SnapshotRead,
        (physical, scopes): &FrozenPlan,
        governor: &MemoryGovernor,
    ) -> Result<ResultSet, ExecError> {
        let topology = StoreProductTopology::new(view);
        let catalog = RefCatalog::new(topology.read());
        execute(
            physical,
            scopes,
            &topology,
            &catalog,
            &HashMap::new(),
            db.database_id(),
            governor,
            Caps::default(),
        )
    }

    fn execute_profile_over_controlled(
        db: &Database,
        (physical, scopes): &FrozenPlan,
        governor: &MemoryGovernor,
        cancel: Option<&CancellationToken>,
        deadline: Option<Deadline>,
    ) -> ProfileOutcome {
        let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
        let catalog = RefCatalog::new(topology.read());
        execute_profile_controlled(
            physical,
            scopes,
            &topology,
            &catalog,
            &HashMap::new(),
            db.database_id(),
            governor,
            Caps::default(),
            cancel,
            deadline,
        )
    }

    fn profile_error_code(outcome: ProfileOutcome) -> ErrorCode {
        match outcome {
            ProfileOutcome::Failed(error) | ProfileOutcome::Partial { error, .. } => error.code(),
            ProfileOutcome::Complete { .. } => panic!("controlled build unexpectedly completed"),
        }
    }

    fn execute_frozen_write(
        db: &Database,
        (physical, scopes): &FrozenPlan,
        governor: &MemoryGovernor,
        cancel: Option<&CancellationToken>,
        deadline: Option<Deadline>,
    ) -> Result<ResultSet, ExecError> {
        execute_write_and_commit(
            physical,
            scopes,
            db.begin_write()?,
            &HashMap::new(),
            db.database_id(),
            governor,
            Caps::default(),
            cancel,
            deadline,
        )
    }

    fn replace_index_with_decoy(
        db: &Database,
        label: LabelId,
        prop: PropKeyId,
        value: Value,
        decoy: NodeId,
    ) {
        db.drop_index(label, prop).unwrap();
        seed_online_index(db, label, prop, &[(value, decoy)]);
    }

    fn result_pairs(rs: &ResultSet) -> Vec<(u64, u64)> {
        let mut pairs = rs
            .rows
            .iter()
            .map(|row| match (&row[0], &row[1]) {
                (grax_core::ResultCell::Node(a), grax_core::ResultCell::Node(b)) => {
                    (a.id.get(), b.id.get())
                }
                other => panic!("expected two node columns, got {other:?}"),
            })
            .collect::<Vec<_>>();
        pairs.sort_unstable();
        pairs
    }

    fn frozen_ordinary_forms() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("3d-p2-form-matrix").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let key = w.intern_propkey("key").unwrap();
        let name = w.intern_propkey("name").unwrap();
        w.commit().unwrap();

        let mut key_entries = Vec::new();
        let mut name_entries = Vec::new();
        for (number, text) in [(1, "alice"), (2, "albert"), (3, "bob")] {
            let node = db
                .create_node(
                    vec![person],
                    PropMap::from([
                        (key, Value::Int(number)),
                        (name, Value::Str(text.to_owned())),
                    ]),
                )
                .unwrap();
            key_entries.push((Value::Int(number), node));
            name_entries.push((Value::Str(text.to_owned()), node));
        }
        let decoy = db
            .create_node(
                vec![person],
                PropMap::from([(key, Value::Int(99)), (name, Value::Str("zzz".to_owned()))]),
            )
            .unwrap();
        seed_online_index(db, person, key, &key_entries);
        seed_online_index(db, person, name, &name_entries);

        let cases = [
            (
                "ordinary equality",
                "MATCH (a:Person) WHERE a.key = 2 RETURN a",
                vec![key_entries[1].1.get()],
            ),
            (
                "ordinary range",
                "MATCH (a:Person) WHERE a.key >= 2 RETURN a",
                vec![key_entries[1].1.get(), key_entries[2].1.get(), decoy.get()],
            ),
            (
                "ordinary prefix",
                "MATCH (a:Person) WHERE a.name STARTS WITH 'al' RETURN a",
                vec![name_entries[0].1.get(), name_entries[1].1.get()],
            ),
        ];
        let plans = cases
            .iter()
            .map(|(_, src, _)| frozen_plan(db, src))
            .collect::<Vec<_>>();
        for ((name, _, _), (physical, _)) in cases.iter().zip(&plans) {
            let rendered = render_plan(physical).to_string();
            assert!(rendered.contains("IndexSeekScan"), "{name}: {rendered}");
        }

        replace_index_with_decoy(db, person, key, Value::Int(2), decoy);
        replace_index_with_decoy(db, person, name, Value::Str("al".to_owned()), decoy);
        let mut fallback_rows = Vec::new();
        for ((name, _, expected), (physical, scopes)) in cases.iter().zip(&plans) {
            let mut expected = expected.clone();
            expected.sort_unstable();
            let explain = render_plan(physical);
            let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
            let catalog = RefCatalog::new(topology.read());
            let outcome = execute_profile(
                physical,
                scopes,
                &topology,
                &catalog,
                &HashMap::new(),
                db.database_id(),
                &MemoryGovernor::new(1 << 20),
                Caps::default(),
            );
            let ProfileOutcome::Complete { result, plan } = outcome else {
                panic!("{name} fallback PROFILE must complete: {outcome:?}")
            };
            super::phase6b_gate_pass4::assert_zip(&explain.segments, &plan.segments);
            let actual = node_ids(&result);
            assert_eq!(
                actual, expected,
                "{name}: replacement generation must not be consumed"
            );
            fallback_rows.push(actual);
        }
        db.drop_index(person, key).unwrap();
        db.drop_index(person, name).unwrap();
        for ((name, src, _), actual) in cases.iter().zip(&fallback_rows) {
            assert_eq!(
                *actual,
                node_ids(&run(db, src, &HashMap::new()).unwrap()),
                "{name}: frozen fallback must equal a freshly planned scan-only oracle"
            );
        }

        owned.close().unwrap();
    }

    fn frozen_uncorrelated_applied_forms() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("3d-p2-uncorrelated").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let key = w.intern_propkey("key").unwrap();
        let name = w.intern_propkey("name").unwrap();
        w.intern_reltype("R").unwrap();
        w.commit().unwrap();
        let anchor = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
            .unwrap();
        let b2 = db
            .create_node(
                vec![person],
                PropMap::from([
                    (key, Value::Int(2)),
                    (name, Value::Str("albert".to_owned())),
                ]),
            )
            .unwrap();
        let b3 = db
            .create_node(
                vec![person],
                PropMap::from([(key, Value::Int(3)), (name, Value::Str("bob".to_owned()))]),
            )
            .unwrap();
        let decoy = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(99))]))
            .unwrap();
        seed_online_index(
            db,
            person,
            key,
            &[
                (Value::Int(1), anchor),
                (Value::Int(2), b2),
                (Value::Int(3), b3),
            ],
        );
        seed_online_index(
            db,
            person,
            name,
            &[
                (Value::Str("albert".to_owned()), b2),
                (Value::Str("bob".to_owned()), b3),
            ],
        );
        let cases = [
            (
                "uncorrelated equality",
                "MATCH (a:Person {key: 1}), (b:Person {key: 2}) \
                 CREATE (a)-[:R]->(b) RETURN b",
                vec![b2.get()],
            ),
            (
                "uncorrelated range",
                "MATCH (a:Person {key: 1}), (b:Person) WHERE b.key >= 2 \
                 CREATE (a)-[:R]->(b) RETURN b",
                vec![b2.get(), b3.get(), decoy.get()],
            ),
            (
                "uncorrelated prefix",
                "MATCH (a:Person {key: 1}), (b:Person) WHERE b.name STARTS WITH 'al' \
                 CREATE (a)-[:R]->(b) RETURN b",
                vec![b2.get()],
            ),
        ];
        let plans = cases
            .iter()
            .map(|(_, src, _)| frozen_plan(db, src))
            .collect::<Vec<_>>();
        for ((name, _, _), plan) in cases.iter().zip(&plans) {
            assert!(
                render_plan(&plan.0).to_string().contains("ApplySeek"),
                "{name} must exercise the uncorrelated applied consumer"
            );
        }
        replace_index_with_decoy(db, person, key, Value::Int(2), decoy);
        replace_index_with_decoy(db, person, name, Value::Str("al".to_owned()), decoy);
        let mut fallback_rows = Vec::new();
        for ((name, _, expected), plan) in cases.iter().zip(&plans) {
            let explain = render_plan(&plan.0);
            let outcome = execute_profile_and_commit(
                &plan.0,
                &plan.1,
                db.begin_write().unwrap(),
                &HashMap::new(),
                db.database_id(),
                &MemoryGovernor::new(1 << 20),
                Caps::default(),
            );
            let ProfileOutcome::Complete { result, plan } = outcome else {
                panic!("{name} fallback PROFILE must complete: {outcome:?}")
            };
            super::phase6b_gate_pass4::assert_zip(&explain.segments, &plan.segments);
            let actual = node_ids(&result);
            assert_eq!(actual, *expected, "{name}");
            fallback_rows.push(actual);
        }
        assert_eq!(db.edge_count().unwrap(), 5);

        db.drop_index(person, key).unwrap();
        db.drop_index(person, name).unwrap();
        for ((name, src, _), actual) in cases.iter().zip(&fallback_rows) {
            assert_eq!(
                *actual,
                node_ids(&run_write_and_commit(db, src).unwrap()),
                "{name}: frozen fallback must equal a freshly planned scan-only oracle"
            );
        }
        assert_eq!(db.edge_count().unwrap(), 10);

        let edge_frontier = db.edge_count().unwrap();
        let token = CancellationToken::new();
        token.cancel();
        assert_eq!(
            execute_frozen_write(
                db,
                &plans[0],
                &MemoryGovernor::new(1 << 20),
                Some(&token),
                None,
            )
            .unwrap_err()
            .code(),
            ErrorCode::Cancelled
        );
        assert_eq!(db.edge_count().unwrap(), edge_frontier);
        assert_eq!(
            execute_frozen_write(
                db,
                &plans[0],
                &MemoryGovernor::new(1 << 20),
                None,
                Some(Deadline::after(std::time::Duration::ZERO)),
            )
            .unwrap_err()
            .code(),
            ErrorCode::DeadlineExceeded
        );
        assert_eq!(db.edge_count().unwrap(), edge_frontier);
        assert_eq!(
            execute_frozen_write(db, &plans[0], &MemoryGovernor::new(0), None, None)
                .unwrap_err()
                .code(),
            ErrorCode::ResourceLimit
        );
        assert_eq!(
            db.edge_count().unwrap(),
            edge_frontier,
            "fallback must finish its governed read frontier before any mutation commits"
        );

        owned.close().unwrap();
    }

    fn has_build_set(plan: &PhysicalPlan) -> bool {
        fn op_has_build_set(op: &PhysicalOp) -> bool {
            match op {
                PhysicalOp::ExpandInto {
                    target: grax_query::PhysicalCloseTarget::BuildSet { .. },
                    ..
                }
                | PhysicalOp::VarLengthExpand {
                    target: grax_query::PhysicalVarTarget::Set { .. },
                    ..
                } => true,
                PhysicalOp::ResidualFilter { child, .. }
                | PhysicalOp::Expand { child, .. }
                | PhysicalOp::ExpandInto { child, .. }
                | PhysicalOp::VarLengthExpand { child, .. }
                | PhysicalOp::ApplySeek { child, .. } => op_has_build_set(child),
                // Core-P6B sub-slice 4a: the generator carries an *optional* driving child, so it
                // cannot join the borrowed-child arm above.
                PhysicalOp::ApplyUnwind { child, .. } => {
                    child.as_deref().is_some_and(op_has_build_set)
                }
                PhysicalOp::Unit { .. }
                | PhysicalOp::EmptyScan { .. }
                | PhysicalOp::Unsupported { .. }
                | PhysicalOp::AllNodesScan { .. }
                | PhysicalOp::LabelScan { .. }
                | PhysicalOp::IndexSeekScan { .. } => false,
            }
        }
        match plan {
            PhysicalPlan::Scan(op) => op_has_build_set(op),
            PhysicalPlan::Selection { input, .. }
            | PhysicalPlan::Projection { input, .. }
            | PhysicalPlan::Aggregate { input, .. }
            | PhysicalPlan::OrderBy { input, .. }
            | PhysicalPlan::Skip { input, .. }
            | PhysicalPlan::Limit { input, .. }
            | PhysicalPlan::Create { input, .. }
            | PhysicalPlan::SetProp { input, .. }
            | PhysicalPlan::Remove { input, .. }
            | PhysicalPlan::Delete { input, .. } => has_build_set(input),
        }
    }

    fn frozen_fixed_and_variable_build_sets() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("3d-p2-build-sets").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let key = w.intern_propkey("key").unwrap();
        let rel = w.intern_reltype("R").unwrap();
        w.commit().unwrap();
        let a = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
            .unwrap();
        let middle = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(9))]))
            .unwrap();
        let b = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(2))]))
            .unwrap();
        let distractor = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(3))]))
            .unwrap();
        let decoy = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(99))]))
            .unwrap();
        let w = db.begin_write().unwrap();
        w.create_edge(a, middle, rel, PropMap::new()).unwrap();
        w.create_edge(middle, b, rel, PropMap::new()).unwrap();
        w.create_edge(middle, distractor, rel, PropMap::new())
            .unwrap();
        w.commit().unwrap();
        seed_online_index(
            db,
            person,
            key,
            &[
                (Value::Int(1), a),
                (Value::Int(9), middle),
                (Value::Int(2), b),
                (Value::Int(3), distractor),
            ],
        );
        let fixed_src = "MATCH (a:Person {key: 1})-[:R]->(m:Person)-[:R]->\
                         (b:Person {key: 2}) RETURN m";
        let variable_src = "MATCH (a:Person {key: 1})-[:R*1..2]->(b:Person {key: 2}) RETURN b";
        let fixed = frozen_plan(db, fixed_src);
        let variable = frozen_plan(db, variable_src);
        for (name, plan) in [("fixed", &fixed), ("variable", &variable)] {
            let PhysicalStatement::Query(query) = &plan.0.statement else {
                panic!("expected query")
            };
            assert!(
                query.segments.iter().any(has_build_set),
                "{name} fixture must exercise a build-set consumer"
            );
        }

        db.drop_index(person, key).unwrap();
        seed_online_index(
            db,
            person,
            key,
            &[(Value::Int(1), decoy), (Value::Int(2), decoy)],
        );

        for (name, plan) in [("fixed", &fixed), ("variable", &variable)] {
            // The fallback label cursor itself needs 4096 bytes. This ceiling also admits the raw
            // Vec's conservative capacity charges (at most 128 bytes for these five ids), but not
            // the overlapping 80-byte hashed-set estimate. Refusal therefore happens after cursor
            // admission, at the governed set-construction frontier, for both consumers.
            let tight = MemoryGovernor::new(4224);
            assert_eq!(
                profile_error_code(execute_profile_over_controlled(
                    db, plan, &tight, None, None,
                )),
                ErrorCode::ResourceLimit,
                "{name} fallback must govern its temporary ids and final set"
            );
            assert_eq!(tight.in_use(), 0, "{name} resource failure leaked a charge");

            let token = CancellationToken::new();
            token.cancel();
            let cancelled = MemoryGovernor::new(1 << 20);
            assert_eq!(
                profile_error_code(execute_profile_over_controlled(
                    db,
                    plan,
                    &cancelled,
                    Some(&token),
                    None,
                )),
                ErrorCode::Cancelled,
                "{name} fallback must observe cancellation during compilation"
            );
            assert_eq!(cancelled.in_use(), 0, "{name} cancellation leaked a charge");

            let expired = MemoryGovernor::new(1 << 20);
            assert_eq!(
                profile_error_code(execute_profile_over_controlled(
                    db,
                    plan,
                    &expired,
                    None,
                    Some(Deadline::after(std::time::Duration::ZERO)),
                )),
                ErrorCode::DeadlineExceeded,
                "{name} fallback must observe deadlines during compilation"
            );
            assert_eq!(
                expired.in_use(),
                0,
                "{name} deadline failure leaked a charge"
            );

            let both_token = CancellationToken::new();
            both_token.cancel();
            let no_cursor_budget = MemoryGovernor::new(0);
            assert_eq!(
                profile_error_code(execute_profile_over_controlled(
                    db,
                    plan,
                    &no_cursor_budget,
                    Some(&both_token),
                    Some(Deadline::after(std::time::Duration::ZERO)),
                )),
                ErrorCode::Cancelled,
                "{name} cancellation must beat both deadline and cursor-resource refusal"
            );
            assert_eq!(
                no_cursor_budget.in_use(),
                0,
                "{name} cancel-first refusal leaked a charge"
            );
        }

        let cases = [
            ("fixed", fixed_src, &fixed, vec![middle.get()]),
            ("variable", variable_src, &variable, vec![b.get()]),
        ];
        let mut fallback_rows = Vec::new();
        for (name, _, (physical, scopes), expected) in &cases {
            let explain = render_plan(physical);
            let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
            let catalog = RefCatalog::new(topology.read());
            let outcome = execute_profile(
                physical,
                scopes,
                &topology,
                &catalog,
                &HashMap::new(),
                db.database_id(),
                &MemoryGovernor::new(1 << 20),
                Caps::default(),
            );
            let ProfileOutcome::Complete { result, plan } = outcome else {
                panic!("{name} fallback PROFILE must complete: {outcome:?}")
            };
            super::phase6b_gate_pass4::assert_zip(&explain.segments, &plan.segments);
            let actual = node_ids(&result);
            assert_eq!(&actual, expected, "{name} replacement fallback");
            fallback_rows.push(actual);
        }
        db.drop_index(person, key).unwrap();
        for ((name, src, _, _), actual) in cases.iter().zip(&fallback_rows) {
            assert_eq!(
                *actual,
                node_ids(&run(db, src, &HashMap::new()).unwrap()),
                "{name}: build-set fallback must equal a freshly planned scan-only oracle"
            );
        }

        owned.close().unwrap();
    }

    fn frozen_correlated_and_stacked_forms() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("3d-p2-correlated").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        {
            let w = db.begin_write().unwrap();
            let person = w.intern_label("Person").unwrap();
            let driver = w.intern_label("Driver").unwrap();
            let key = w.intern_propkey("key").unwrap();
            let left_key = w.intern_propkey("left").unwrap();
            let right_key = w.intern_propkey("right").unwrap();
            w.intern_reltype("R").unwrap();
            w.commit().unwrap();

            let p1 = db
                .create_node(vec![person], PropMap::from([(key, Value::Int(1))]))
                .unwrap();
            let p2 = db
                .create_node(vec![person], PropMap::from([(key, Value::Int(2))]))
                .unwrap();
            let p2_duplicate = db
                .create_node(vec![person], PropMap::from([(key, Value::Int(2))]))
                .unwrap();
            let decoy = db
                .create_node(vec![person], PropMap::from([(key, Value::Int(99))]))
                .unwrap();
            for value in [
                Value::Int(2),
                Value::Int(2),
                Value::Null,
                Value::List(vec![Value::Int(2)]),
                Value::Map(BTreeMap::from([("k".to_owned(), Value::Int(2))])),
            ] {
                db.create_node(vec![driver], PropMap::from([(key, value)]))
                    .unwrap();
            }
            db.create_node(
                vec![driver],
                PropMap::from([(left_key, Value::Int(1)), (right_key, Value::Int(2))]),
            )
            .unwrap();
            seed_online_index(
                db,
                person,
                key,
                &[
                    (Value::Int(1), p1),
                    (Value::Int(2), p2),
                    (Value::Int(2), p2_duplicate),
                ],
            );

            let correlated = frozen_plan(
                db,
                "MATCH (d:Driver) WITH d MATCH (a:Person {key: d.key}) RETURN a",
            );
            let stacked = frozen_plan(
                db,
                "MATCH (d:Driver) WITH d MATCH (a:Person {key: d.left}), \
             (b:Person {key: d.right}) CREATE (a)-[:R]->(b) RETURN a, b",
            );
            assert!(render_plan(&correlated.0).to_string().contains("ApplySeek"));
            assert!(
                render_plan(&stacked.0)
                    .to_string()
                    .matches("ApplySeek")
                    .count()
                    >= 2
            );

            let held = db.snapshot_read().unwrap();
            replace_index_with_decoy(db, person, key, Value::Int(2), decoy);

            let expected = vec![p2.get(), p2.get(), p2_duplicate.get(), p2_duplicate.get()];
            assert_eq!(
                node_ids(
                    &execute_over(db, held, &correlated, &MemoryGovernor::new(1 << 20)).unwrap()
                ),
                expected,
                "a post-snapshot replacement must be invisible to every later driving row"
            );
            let correlated_explain = render_plan(&correlated.0);
            let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
            let catalog = RefCatalog::new(topology.read());
            let correlated_outcome = execute_profile(
                &correlated.0,
                &correlated.1,
                &topology,
                &catalog,
                &HashMap::new(),
                db.database_id(),
                &MemoryGovernor::new(1 << 20),
                Caps::default(),
            );
            let ProfileOutcome::Complete {
                result: correlated_result,
                plan: correlated_profile,
            } = correlated_outcome
            else {
                panic!("correlated fallback PROFILE must complete: {correlated_outcome:?}")
            };
            super::phase6b_gate_pass4::assert_zip(
                &correlated_explain.segments,
                &correlated_profile.segments,
            );
            assert_eq!(
            node_ids(&correlated_result),
            expected,
            "a pre-execution replacement must freeze the scan route and preserve difficult values"
        );

            let stacked_explain = render_plan(&stacked.0);
            let stacked_outcome = execute_profile_and_commit(
                &stacked.0,
                &stacked.1,
                db.begin_write().unwrap(),
                &HashMap::new(),
                db.database_id(),
                &MemoryGovernor::new(1 << 20),
                Caps::default(),
            );
            let ProfileOutcome::Complete {
                result: stacked_result,
                plan: stacked_profile,
            } = stacked_outcome
            else {
                panic!("stacked fallback PROFILE must complete: {stacked_outcome:?}")
            };
            super::phase6b_gate_pass4::assert_zip(
                &stacked_explain.segments,
                &stacked_profile.segments,
            );
            assert_eq!(
                result_pairs(&stacked_result),
                vec![(p1.get(), p2.get()), (p1.get(), p2_duplicate.get())],
                "both stacked applied seeks must use the same frozen fallback contract"
            );
        }
        owned.close().unwrap();
    }

    pub(super) fn run_all_seek_consumers() {
        frozen_ordinary_forms();
        frozen_uncorrelated_applied_forms();
        frozen_correlated_and_stacked_forms();
        frozen_fixed_and_variable_build_sets();
    }
}

mod phase6b_gate {
    use super::*;

    // Keep the acceptance contract's published, exactly-filterable gate paths. The substantive
    // fixtures predate this module and remain shared with their narrower regression tests above.
    #[test]
    fn value_anchored_component_seeding() {
        super::value_anchored_component_seeding();
    }

    #[test]
    fn seek_correlated_row() {
        super::seek_correlated_row();
    }

    #[test]
    fn seek_correlated_edge_cases() {
        super::seek_correlated_edge_cases();
    }

    #[test]
    fn seek_inline_parameter() {
        super::seek_inline_parameter_selects_online_index();
    }

    #[test]
    fn seek_pushed_where() {
        super::seek_pushed_where_selects_online_index();
    }

    fn execute_frozen_plan(
        db: &Database,
        physical: &PhysicalParsedStatement,
        scopes: &[BTreeMap<String, Slot>],
    ) -> Result<ResultSet, ExecError> {
        let topo = StoreProductTopology::new(db.snapshot_read()?);
        let catalog = RefCatalog::new(topo.read());
        execute(
            physical,
            scopes,
            &topo,
            &catalog,
            &HashMap::new(),
            db.database_id(),
            &MemoryGovernor::new(1 << 20),
            Caps::default(),
        )
    }

    #[test]
    fn index_snapshot_consistent_statement() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("exact-target-ordinary-route").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let key = w.intern_propkey("key").unwrap();
        w.commit().unwrap();

        let expected = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(7))]))
            .unwrap();
        let decoy = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(9))]))
            .unwrap();
        let (generation_a_id, generation_a) =
            seed_online_index(db, person, key, &[(Value::Int(7), expected)]);

        let parsed = parse_statement("MATCH (a:Person) WHERE a.key = 7 RETURN a").unwrap();
        let planning_view = db.snapshot_read().unwrap();
        let planning_catalog = RefCatalog::new(&planning_view);
        let bound = bind_statement(&parsed, &planning_catalog).unwrap();
        let scopes: Vec<BTreeMap<String, Slot>> = match &bound.statement {
            BoundStatement::Query(query) => query
                .segments
                .iter()
                .map(|segment| segment.scope.clone())
                .collect(),
            _ => panic!("expected query"),
        };
        let physical = physical_plan_over(db, &planning_view, &parsed);
        drop(planning_view);

        let PhysicalStatement::Query(query) = &physical.statement else {
            panic!("expected query");
        };
        match seed_scan_of(&query.segments[0]) {
            PhysicalOp::IndexSeekScan {
                key: planned_key,
                selected,
                ..
            } => {
                assert_eq!(*planned_key, selected.key);
                assert_eq!(selected.index_id, generation_a_id);
                assert_eq!(selected.generation, generation_a);
            }
            other => panic!("expected a frozen index seek, got {other:?}"),
        }
        assert!(
            render_plan(&physical).to_string().contains("IndexSeekScan"),
            "EXPLAIN must retain the prepared seek shape when execution later falls back"
        );
        assert_eq!(
            node_ids(&execute_frozen_plan(db, &physical, &scopes).unwrap()),
            vec![expected.get()]
        );

        for state in [
            IndexState::Building,
            IndexState::Failed,
            IndexState::Dropping,
        ] {
            let w = db.begin_write().unwrap();
            w.set_index_catalog(
                generation_a_id,
                generation_a,
                &CatalogRow {
                    state,
                    error: (state == IndexState::Failed).then(|| "injected failure".to_string()),
                    watermark: None,
                    job_id: None,
                },
            )
            .unwrap();
            w.commit().unwrap();
            assert_eq!(
                node_ids(&execute_frozen_plan(db, &physical, &scopes).unwrap()),
                vec![expected.get()],
                "a frozen plan must scan-fallback when generation A is {state:?}"
            );
        }

        db.drop_index(person, key).unwrap();
        assert_eq!(
            node_ids(&execute_frozen_plan(db, &physical, &scopes).unwrap()),
            vec![expected.get()],
            "a withdrawn logical definition must scan-fallback without changing the plan"
        );

        let w = db.begin_write().unwrap();
        let generation_b_id = w.next_index_id().unwrap();
        let generation_b = w.next_generation(generation_b_id).unwrap();
        w.set_index_definition(person, key, generation_b_id, generation_b)
            .unwrap();
        w.set_index_catalog(
            generation_b_id,
            generation_b,
            &CatalogRow {
                state: IndexState::Online,
                error: None,
                watermark: None,
                job_id: None,
            },
        )
        .unwrap();
        let encoded_seven = grax_storage::order_key::encode(&Value::Int(7)).unwrap();
        w.prop_index_insert(generation_b_id, generation_b, &encoded_seven, decoy)
            .unwrap();
        w.commit().unwrap();

        assert_eq!(
            node_ids(&execute_frozen_plan(db, &physical, &scopes).unwrap()),
            vec![expected.get()],
            "the frozen plan must scan-fallback instead of following replacement generation B"
        );

        super::phase6b_3d_pass2::run_all_seek_consumers();

        owned.close().unwrap();
    }

    #[test]
    fn plan_family_explain_profile_zip() {
        super::phase6b_gate_pass4::run_plan_family_explain_profile_zip();
    }

    #[test]
    fn seek_range_prefix() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("range-promotion").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let key = w.intern_propkey("key").unwrap();
        let name = w.intern_propkey("name").unwrap();
        w.commit().unwrap();
        let mut entries = Vec::new();
        let mut name_entries = Vec::new();
        for (value, node_name) in [(1, "alice"), (2, "bob"), (3, "anna")] {
            let node = db
                .create_node(
                    vec![person],
                    PropMap::from([
                        (key, Value::Int(value)),
                        (name, Value::Str(node_name.to_string())),
                    ]),
                )
                .unwrap();
            entries.push((Value::Int(value), node));
            name_entries.push((Value::Str(node_name.to_string()), node));
        }
        seed_online_index(db, person, key, &entries);
        seed_online_index(db, person, name, &name_entries);

        let cases = [
            ("a.key < 3", vec![entries[0].1.get(), entries[1].1.get()]),
            ("a.key <= 2", vec![entries[0].1.get(), entries[1].1.get()]),
            ("a.key > 1", vec![entries[1].1.get(), entries[2].1.get()]),
            ("a.key >= 2", vec![entries[1].1.get(), entries[2].1.get()]),
            ("3 > a.key", vec![entries[0].1.get(), entries[1].1.get()]),
            ("2 >= a.key", vec![entries[0].1.get(), entries[1].1.get()]),
            ("1 < a.key", vec![entries[1].1.get(), entries[2].1.get()]),
            ("2 <= a.key", vec![entries[1].1.get(), entries[2].1.get()]),
        ];
        for (predicate, expected) in cases {
            let query = format!("MATCH (a:Person) WHERE {predicate} RETURN a");
            assert_eq!(
                node_ids(&run(db, &query, &HashMap::new()).expect("range executes")),
                expected,
                "normalization failed for {predicate}"
            );
        }

        let bounded =
            parse_statement("MATCH (a:Person) WHERE a.key >= $lo AND a.key < $hi RETURN a")
                .unwrap();
        let physical = physical_plan(db, &bounded);
        let PhysicalStatement::Query(query) = &physical.statement else {
            panic!("expected query");
        };
        match seed_scan_of(&query.segments[0]) {
            PhysicalOp::IndexSeekScan {
                key: selected,
                seek,
                pushed_where,
                ..
            } => {
                assert_eq!(selected.prop, key);
                assert!(matches!(
                    seek,
                    SeekSource::Conjuncts(atoms)
                        if matches!(
                            atoms.as_slice(),
                            [
                                SeekAtom::Lower { value: ValueSource::Parameter(lo), inclusive: true },
                                SeekAtom::Upper { value: ValueSource::Parameter(hi), inclusive: false },
                            ] if lo == "lo" && hi == "hi"
                        )
                ));
                assert_eq!(pushed_where.len(), 2, "both bounds remain residual");
            }
            other => panic!("published bounded range must seek, got {other:?}"),
        }
        let params = HashMap::from([
            ("lo".to_string(), Value::Int(2)),
            ("hi".to_string(), Value::Int(3)),
        ]);
        assert_eq!(
            node_ids(&run_parsed(db, &bounded, &params).expect("bounded range executes")),
            vec![entries[1].1.get()]
        );
        for invalid in [
            Value::Null,
            Value::Bool(true),
            Value::Float(f64::NAN),
            Value::Bytes(vec![1]),
        ] {
            let params = HashMap::from([
                ("lo".to_string(), invalid),
                ("hi".to_string(), Value::Int(3)),
            ]);
            assert!(run_parsed(db, &bounded, &params)
                .expect("invalid range bounds are empty facts")
                .rows
                .is_empty());
        }

        let multi_key = parse_statement(
            "MATCH (a:Person) WHERE a.key >= 2 AND a.name STARTS WITH 'a' RETURN a",
        )
        .unwrap();
        let multi_plan = physical_plan(db, &multi_key);
        let PhysicalStatement::Query(query) = &multi_plan.statement else {
            panic!("expected query");
        };
        match seed_scan_of(&query.segments[0]) {
            PhysicalOp::IndexSeekScan {
                key: selected,
                seek,
                pushed_where,
                ..
            } => {
                assert_eq!(selected.prop, name, "Prefix wins the equal estimate tie");
                assert!(matches!(
                    seek,
                    SeekSource::Conjuncts(atoms)
                        if matches!(atoms.as_slice(), [SeekAtom::Prefix(_)])
                ));
                assert_eq!(pushed_where.len(), 2, "the losing Range remains residual");
            }
            other => panic!("mixed candidates must select one seek, got {other:?}"),
        }
        assert_eq!(
            node_ids(&run_parsed(db, &multi_key, &HashMap::new()).unwrap()),
            vec![entries[2].1.get()],
            "the losing Range residual still filters Prefix candidates"
        );

        let singleton = run(
            db,
            "MATCH (a:Person) WHERE a.key >= 2 AND a.key <= 2 RETURN a",
            &HashMap::new(),
        )
        .unwrap();
        assert_eq!(node_ids(&singleton), vec![entries[1].1.get()]);

        let fold_params = HashMap::from([
            ("weak".to_string(), Value::Int(1)),
            ("strong".to_string(), Value::Int(2)),
            ("weakest".to_string(), Value::Int(0)),
            ("wide".to_string(), Value::Int(4)),
            ("tight".to_string(), Value::Int(2)),
            ("middle".to_string(), Value::Int(3)),
        ]);
        for (pair, expected) in [
            (
                [
                    "MATCH (a:Person) WHERE a.key > $weak AND a.key >= $strong AND a.key > $weakest RETURN a",
                    "MATCH (a:Person) WHERE a.key > $weakest AND a.key > $weak AND a.key >= $strong RETURN a",
                ],
                vec![entries[1].1.get(), entries[2].1.get()],
            ),
            (
                [
                    "MATCH (a:Person) WHERE a.key < $wide AND a.key <= $tight AND a.key < $middle RETURN a",
                    "MATCH (a:Person) WHERE a.key < $middle AND a.key < $wide AND a.key <= $tight RETURN a",
                ],
                vec![entries[0].1.get(), entries[1].1.get()],
            ),
        ] {
            let first = parse_statement(pair[0]).unwrap();
            let reordered = parse_statement(pair[1]).unwrap();
            assert_eq!(
                render_plan(&physical_plan(db, &first)),
                render_plan(&physical_plan(db, &reordered)),
                "three-bound all-parameter fold must be plan-order independent"
            );
            assert_eq!(
                node_ids(&run_parsed(db, &first, &fold_params).unwrap()),
                expected
            );
            assert_eq!(
                node_ids(&run_parsed(db, &reordered, &fold_params).unwrap()),
                expected
            );
        }

        let numeric_tie_a =
            parse_statement("MATCH (a:Person) WHERE a.key > 1 AND a.key > 1.0 RETURN a").unwrap();
        let numeric_tie_b =
            parse_statement("MATCH (a:Person) WHERE a.key > 1.0 AND a.key > 1 RETURN a").unwrap();
        assert_eq!(
            render_plan(&physical_plan(db, &numeric_tie_a)),
            render_plan(&physical_plan(db, &numeric_tie_b)),
            "numeric order-key equivalents must render identically under reordering"
        );
        assert_eq!(
            node_ids(&run_parsed(db, &numeric_tie_a, &HashMap::new()).unwrap()),
            vec![entries[1].1.get(), entries[2].1.get()]
        );

        let eq_contradictory_range = parse_statement(
            "MATCH (a:Person) WHERE a.key = 2 AND a.key > 3 AND a.key < 1 RETURN a",
        )
        .unwrap();
        let eq_contradictory_plan_a = physical_plan(db, &eq_contradictory_range);
        let eq_contradictory_plan_b = physical_plan(db, &eq_contradictory_range);
        assert_eq!(
            render_plan(&eq_contradictory_plan_a),
            render_plan(&eq_contradictory_plan_b),
            "Eq plus an absorbing contradictory Range must plan identically on repetition"
        );
        let PhysicalStatement::Query(query) = &eq_contradictory_plan_a.statement else {
            panic!("expected query");
        };
        match seed_scan_of(&query.segments[0]) {
            PhysicalOp::IndexSeekScan {
                seek, pushed_where, ..
            } => {
                assert!(matches!(
                    seek,
                    SeekSource::Conjuncts(atoms)
                        if matches!(
                            atoms.as_slice(),
                            [SeekAtom::Eq(_), SeekAtom::Lower { .. }, SeekAtom::Upper { .. }]
                        )
                ));
                assert_eq!(pushed_where.len(), 3);
            }
            other => panic!("Eq plus contradictory Range must retain its source, got {other:?}"),
        }

        for contradictory in [
            "MATCH (a:Person) WHERE a.key = 2 AND a.key > 3 AND a.key < 1 RETURN a",
            "MATCH (a:Person) WHERE a.name STARTS WITH 'a' AND a.name >= 'z' AND a.name < 'b' RETURN a",
            "MATCH (a:Person) WHERE a.key > 1 AND a.key < 'z' RETURN a",
        ] {
            assert!(run(db, contradictory, &HashMap::new())
                .expect("range contradictions are empty facts")
                .rows
                .is_empty());
        }

        let three_family_a = parse_statement(
            "MATCH (a:Person) WHERE a.name = 'anna' AND a.name STARTS WITH 'a' AND a.name >= 'a' AND a.name < 'z' RETURN a",
        )
        .unwrap();
        let three_family_b = parse_statement(
            "MATCH (a:Person) WHERE a.name < 'z' AND a.name >= 'a' AND a.name STARTS WITH 'a' AND a.name = 'anna' RETURN a",
        )
        .unwrap();
        let plan_a = physical_plan(db, &three_family_a);
        let plan_b = physical_plan(db, &three_family_b);
        assert_eq!(render_plan(&plan_a), render_plan(&plan_b));
        let PhysicalStatement::Query(query) = &plan_a.statement else {
            panic!("expected query");
        };
        match seed_scan_of(&query.segments[0]) {
            PhysicalOp::IndexSeekScan {
                seek, pushed_where, ..
            } => {
                assert!(matches!(
                    seek,
                    SeekSource::Conjuncts(atoms)
                        if matches!(
                            atoms.as_slice(),
                            [SeekAtom::Eq(_), SeekAtom::Prefix(_), SeekAtom::Lower { .. }, SeekAtom::Upper { .. }]
                        )
                ));
                assert_eq!(pushed_where.len(), 4);
            }
            other => panic!("three-family group must select one seek, got {other:?}"),
        }
        assert_eq!(
            node_ids(&run_parsed(db, &three_family_a, &HashMap::new()).unwrap()),
            vec![entries[2].1.get()]
        );

        let huge_hi = Value::Str("\u{10ffff}".repeat(3_000));
        let huge_lo = Value::Str("\0".repeat(3_000));
        let huge_mid = Value::Str(format!("a{}", "k".repeat(3_000)));
        for (source, params) in [
            (
                "MATCH (a:Person) WHERE a.name >= 'a' AND a.name < $huge_hi RETURN a",
                HashMap::from([("huge_hi".to_string(), huge_hi.clone())]),
            ),
            (
                "MATCH (a:Person) WHERE a.name > $huge_lo AND a.name < 'z' RETURN a",
                HashMap::from([("huge_lo".to_string(), huge_lo.clone())]),
            ),
            (
                "MATCH (a:Person) WHERE a.name > $huge_mid AND a.name > 'a' RETURN a",
                HashMap::from([("huge_mid".to_string(), huge_mid.clone())]),
            ),
            (
                "MATCH (a:Person) WHERE a.name > $huge_lo AND a.name < $huge_hi RETURN a",
                HashMap::from([
                    ("huge_lo".to_string(), huge_lo.clone()),
                    ("huge_hi".to_string(), huge_hi.clone()),
                ]),
            ),
        ] {
            let parsed = parse_statement(source).unwrap();
            let physical = physical_plan(db, &parsed);
            let PhysicalStatement::Query(query) = &physical.statement else {
                panic!("expected query");
            };
            match seed_scan_of(&query.segments[0]) {
                PhysicalOp::IndexSeekScan {
                    seek, pushed_where, ..
                } => {
                    assert!(matches!(seek, SeekSource::Conjuncts(atoms) if atoms.len() == 2));
                    assert_eq!(
                        pushed_where.len(),
                        2,
                        "an oversized atom must remain in the original residual"
                    );
                }
                other => panic!("oversized recovery starts from a promoted range, got {other:?}"),
            }
            assert_eq!(
                node_ids(&run_parsed(db, &parsed, &params).unwrap()),
                vec![entries[0].1.get(), entries[1].1.get(), entries[2].1.get()],
                "oversized removal must preserve every row satisfying the residual: {source}"
            );
        }

        for excluded in [
            "a.key <> 2",
            "a.key IN [1, 2]",
            "a.key = 1 OR a.key = 2",
            "a.key IS NOT NULL",
            "a.key ENDS WITH '2'",
            "a.key CONTAINS '2'",
        ] {
            let parsed =
                parse_statement(&format!("MATCH (a:Person) WHERE {excluded} RETURN a")).unwrap();
            let physical = physical_plan(db, &parsed);
            let PhysicalStatement::Query(query) = &physical.statement else {
                panic!("expected query");
            };
            assert!(matches!(
                seed_scan_of(&query.segments[0]),
                PhysicalOp::LabelScan { pushed_where, .. } if pushed_where.len() == 1
            ));
        }

        let published = parse_statement(
            "MATCH (n:Person) WHERE n.key >= 1 AND n.key < 1001 RETURN count(*) AS n",
        )
        .unwrap();
        let published_plan = physical_plan(db, &published);
        let PhysicalStatement::Query(query) = &published_plan.statement else {
            panic!("expected query");
        };
        assert!(matches!(
            seed_scan_of(&query.segments[0]),
            PhysicalOp::IndexSeekScan { .. }
        ));

        owned.close().unwrap();
    }

    fn manifest_section_11(text: &str) -> &str {
        let start = text.find("## 11.").expect("manifest must contain §11");
        let tail = &text[start..];
        let end = tail[1..]
            .find("\n## ")
            .map_or(tail.len(), |offset| offset + 1);
        &tail[..end]
    }

    fn manifest_range_claim_is_included(text: &str) -> bool {
        let section = manifest_section_11(text);
        section.contains("R11 publish decision — RESOLVED: INCLUDED")
            && section.contains("range/prefix index-seek claim **is** published")
    }

    #[test]
    fn manifest_range_claim_applicability() {
        let manifest = include_str!("../../../plan/v1/6b/benchmark-manifest.md");
        assert!(manifest_range_claim_is_included(manifest));
        assert!(!manifest_range_claim_is_included(&manifest.replace(
            "R11 publish decision — RESOLVED: INCLUDED",
            "R11 publish decision — RESOLVED: EXCLUDED",
        )));
        assert!(!manifest_range_claim_is_included(&manifest.replace(
            "range/prefix index-seek claim **is** published",
            "range/prefix index-seek claim is not published",
        )));
    }
}

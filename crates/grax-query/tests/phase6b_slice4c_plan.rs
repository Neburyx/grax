use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{MemoryGovernor, StatementOutcome, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute_profile, execute_statement, lower_physical, lower_statement,
    parse_statement, production_capability_matrix, push_down_filters, render_plan,
    select_seed_and_order, BoundParsedStatement, BoundStatement, Caps, PhysicalParsedStatement,
    PlanArg, PlanNode, ProfileOutcome, ProfiledNode, QueryLogCtx, Slot, DEFAULT_APPLY_UNWIND_LIMIT,
    UNWIND_LIMITS_ID, UNWIND_PLAN_SHAPE_ID, UNWIND_SUBSET_ID,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;

fn scopes_and_carried(
    bound: &BoundParsedStatement,
) -> (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) {
    match &bound.statement {
        BoundStatement::Query(query) => query
            .segments
            .iter()
            .map(|segment| (segment.scope.clone(), segment.carried.clone()))
            .unzip(),
        _ => (Vec::new(), Vec::new()),
    }
}

fn plan(db: &Database, source: &str) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
    let parsed = parse_statement(source).expect("parse");
    let catalog = db.catalog().expect("catalog");
    let bound = bind_statement(&parsed, &catalog).expect("bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = push_down_filters(lower_statement(&bound), &scopes);
    let view = db.snapshot_read().expect("view");
    let index = PropIndex::new(&view);
    let physical = select_seed_and_order(
        logical,
        &carried,
        &StoreGraphStats::new(&view),
        &catalog,
        &index,
    )
    .expect("select");
    (lower_physical(physical, &index), scopes)
}

fn find_explain<'a>(nodes: &'a [PlanNode], found: &mut Vec<&'a PlanNode>) {
    for node in nodes {
        if node.name == "ApplyUnwind" {
            found.push(node);
        }
        find_explain(&node.children, found);
    }
}

fn find_profile<'a>(nodes: &'a [ProfiledNode], found: &mut Vec<&'a ProfiledNode>) {
    for node in nodes {
        if node.name == "ApplyUnwind" {
            found.push(node);
        }
        find_profile(&node.children, found);
    }
}

fn expected_args(slot: &str, shape: &str, caps: Caps) -> Vec<PlanArg> {
    vec![
        ("slot".to_owned(), slot.to_owned()),
        ("source_shape".to_owned(), shape.to_owned()),
        (
            "capability_refs".to_owned(),
            format!("{UNWIND_SUBSET_ID},{UNWIND_LIMITS_ID},{UNWIND_PLAN_SHAPE_ID}"),
        ),
        ("max_rows".to_owned(), caps.max_rows.to_string()),
        (
            "max_unwind_list_len".to_owned(),
            caps.max_unwind_list_len.to_string(),
        ),
        ("byte_policy_ref".to_owned(), UNWIND_LIMITS_ID.to_owned()),
        ("work_policy_ref".to_owned(), UNWIND_LIMITS_ID.to_owned()),
    ]
}

fn assert_refs_resolve(args: &[PlanArg]) {
    let matrix = production_capability_matrix().expect("production matrix");
    let shipped = matrix
        .entries()
        .iter()
        .map(|entry| entry.id().as_str())
        .collect::<std::collections::BTreeSet<_>>();
    for (name, value) in args {
        let refs = match name.as_str() {
            "capability_refs" => value.split(',').collect::<Vec<_>>(),
            "byte_policy_ref" | "work_policy_ref" => vec![value.as_str()],
            _ => continue,
        };
        for reference in refs {
            assert!(
                shipped.contains(reference),
                "plan reference {reference} must resolve in the sole matrix"
            );
        }
    }
}

fn profile(
    db: &Database,
    source: &str,
    params: &HashMap<String, Value>,
    caps: Caps,
) -> ProfileOutcome {
    let (physical, scopes) = plan(db, source);
    let view = db.snapshot_read().expect("view");
    let topology = StoreProductTopology::new(view);
    let catalog = db.catalog().expect("catalog");
    let governor = MemoryGovernor::new(1 << 20);
    execute_profile(
        &physical,
        &scopes,
        &topology,
        &catalog,
        params,
        db.database_id(),
        &governor,
        caps,
    )
}

#[test]
fn default_explain_uses_exact_bounded_refs_and_allowlisted_shapes() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("explain").unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).expect("create");
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let source = "UNWIND $secret_parameter_name AS row WITH row UNWIND row.secret_property_name AS item RETURN item";
    let (physical, _) = plan(db, source);
    let document = render_plan(&physical);
    let mut nodes = Vec::new();
    find_explain(&document.segments, &mut nodes);
    assert_eq!(nodes.len(), 2);

    let defaults = Caps {
        max_rows: DEFAULT_APPLY_UNWIND_LIMIT,
        max_unwind_list_len: DEFAULT_APPLY_UNWIND_LIMIT,
        ..Caps::default()
    };
    assert_eq!(
        nodes[0].args,
        expected_args("Slot(0)", "parameter", defaults)
    );
    assert_eq!(
        nodes[1].args,
        expected_args("Slot(1)", "nested_unwind_map_field", defaults)
    );
    nodes
        .iter()
        .for_each(|node| assert_refs_resolve(&node.args));
    let rendered = format!("{document}");
    assert!(!rendered.contains("secret_parameter_name"));
    assert!(!rendered.contains("secret_property_name"));
    assert!(!rendered.contains(source));
    assert_eq!(nodes[0].id, 1);
    assert_eq!(nodes[1].id, 3);

    drop(nodes);
    drop(document);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn completed_and_partial_profiles_retain_the_actual_custom_caps() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("profile").unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).expect("create");
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let source = "UNWIND $secret_parameter_name AS item RETURN item";
    let params = HashMap::from([(
        "secret_parameter_name".to_owned(),
        Value::List(vec![Value::Int(1), Value::Int(2)]),
    )]);

    let complete_caps = Caps {
        max_rows: 17,
        max_unwind_list_len: 13,
        ..Caps::default()
    };
    let complete = match profile(db, source, &params, complete_caps) {
        ProfileOutcome::Complete { plan, .. } => plan,
        other => panic!("expected complete profile, got {other:?}"),
    };
    let mut complete_nodes = Vec::new();
    find_profile(&complete.segments, &mut complete_nodes);
    assert_eq!(complete_nodes.len(), 1);
    assert_eq!(
        complete_nodes[0].args,
        expected_args("Slot(0)", "parameter", complete_caps)
    );

    let partial_caps = Caps {
        max_rows: 1,
        max_unwind_list_len: 13,
        ..Caps::default()
    };
    let partial = match profile(db, source, &params, partial_caps) {
        ProfileOutcome::Partial { plan, .. } => plan,
        other => panic!("expected partial profile, got {other:?}"),
    };
    let mut partial_nodes = Vec::new();
    find_profile(&partial.segments, &mut partial_nodes);
    assert_eq!(partial_nodes.len(), 1);
    assert_eq!(
        partial_nodes[0].args,
        expected_args("Slot(0)", "parameter", partial_caps)
    );

    for node in complete_nodes.into_iter().chain(partial_nodes) {
        let text = format!("{:?}", node.args);
        assert!(!text.contains("secret_parameter_name"));
        assert!(!text.contains("Int(1)"));
        assert!(!text.contains("Int(2)"));
    }

    drop(complete);
    drop(partial);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn dispatched_explain_reports_the_callers_custom_caps() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("dispatch-explain").unwrap(),
    );
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).expect("create");
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let source = "EXPLAIN UNWIND $rows AS item RETURN item";
    let caps = Caps {
        max_rows: 29,
        max_unwind_list_len: 23,
        ..Caps::default()
    };
    let outcome = execute_statement(
        db,
        source,
        &HashMap::new(),
        &MemoryGovernor::new(1 << 20),
        caps,
        QueryLogCtx::default(),
    )
    .expect("EXPLAIN succeeds without evaluating its parameter");
    let plan = match outcome {
        StatementOutcome::Plan { plan } => plan,
        other => panic!("expected plan, got {other:?}"),
    };
    let unwind = plan.segments[0]
        .children
        .first()
        .expect("projection has ApplyUnwind child");
    let args = unwind
        .args
        .iter()
        .map(|arg| (arg.name.as_str(), arg.value.as_str()))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(args.get("max_rows"), Some(&"29"));
    assert_eq!(args.get("max_unwind_list_len"), Some(&"23"));
    assert!(!format!("{plan:?}").contains("$rows"));

    drop(args);
    drop(plan);
    drop(borrowed);
    owned.close().unwrap();
}

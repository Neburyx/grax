use std::collections::HashMap;

use grax_core::{MemoryGovernor, PropMap, PublicPlanNode, ResultCell, StatementOutcome, Value};
use grax_query::{
    dispatch_statement, execute, execute_dispatched_statement, execute_product, execute_write,
    parse_statement, prepare_statement, prepare_statement_with_product, Caps, ExecError,
    QueryLogCtx,
};
use grax_storage::{Database, RefCatalog, SegmentOutcome};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;

fn profiled_work(nodes: &[PublicPlanNode]) -> u64 {
    nodes
        .iter()
        .map(|node| {
            node.profile.as_ref().map_or(0, |profile| profile.work) + profiled_work(&node.children)
        })
        .sum()
}

#[test]
fn read_dispatch_retains_one_snapshot_and_profiles_the_explicit_product() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("dispatch-snapshot").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let person = write.intern_label("Person").unwrap();
    let name = write.intern_propkey("name").unwrap();
    write
        .create_node(
            vec![person],
            [(name, Value::Str("before".into()))].into_iter().collect(),
        )
        .unwrap();
    write.commit().unwrap();

    let src = "MATCH (n:Person) RETURN n, n.name";
    let dispatched = dispatch_statement(db, src).unwrap();
    assert_eq!(db.open_read_txn_count(), 1);

    db.create_node(
        vec![person],
        [(name, Value::Str("after".into()))].into_iter().collect(),
    )
    .unwrap();

    let governor = MemoryGovernor::new(1 << 20);
    let params = HashMap::new();
    let outcome = execute_dispatched_statement(
        src,
        dispatched,
        &params,
        &governor,
        Caps::default(),
        QueryLogCtx::default(),
    )
    .unwrap();
    match outcome {
        StatementOutcome::Rows { rows, .. } => {
            assert_eq!(rows.len(), 1, "the later commit must remain invisible");
            assert!(matches!(rows[0][0], ResultCell::Node(_)));
            assert!(matches!(
                &rows[0][1],
                ResultCell::Value(Value::Str(value)) if value == "before"
            ));
        }
        other => panic!("expected rows, got {other:?}"),
    }
    assert_eq!(db.open_read_txn_count(), 0);

    let profile_src = "PROFILE MATCH (n:Person) RETURN n";
    let profiled = dispatch_statement(db, profile_src).unwrap();
    assert_eq!(db.open_read_txn_count(), 1);
    let outcome = execute_dispatched_statement(
        profile_src,
        profiled,
        &params,
        &governor,
        Caps::default(),
        QueryLogCtx::default(),
    )
    .unwrap();
    match outcome {
        StatementOutcome::Plan { plan } => {
            assert!(
                profiled_work(&plan.segments) > 0,
                "PROFILE must record real work"
            );
        }
        other => panic!("expected profiled plan, got {other:?}"),
    }
    assert_eq!(db.open_read_txn_count(), 0);
    owned.close().unwrap();
}

#[test]
fn write_dispatch_uses_local_reads_and_preserves_eager_atomicity() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("dispatch-local-write").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let person = write.intern_label("Person").unwrap();
    let name = write.intern_propkey("name").unwrap();
    let first = write
        .create_node(
            vec![person],
            [(name, Value::Str("A".into()))].into_iter().collect(),
        )
        .unwrap();
    let second = write
        .create_node(
            vec![person],
            [(name, Value::Str("B".into()))].into_iter().collect(),
        )
        .unwrap();
    write.commit().unwrap();

    let held = db.snapshot_read().unwrap();
    assert_eq!(db.open_read_txn_count(), 1);
    let governor = MemoryGovernor::new(1 << 20);
    let params = HashMap::new();
    let set_src = "MATCH (n:Person) SET n.name = n.name + '!' RETURN n.name";
    let set = dispatch_statement(db, set_src).unwrap();
    assert_eq!(
        db.open_read_txn_count(),
        1,
        "write dispatch must not register a snapshot"
    );
    let set_outcome = execute_dispatched_statement(
        set_src,
        set,
        &params,
        &governor,
        Caps::default(),
        QueryLogCtx::default(),
    )
    .unwrap();
    match set_outcome {
        StatementOutcome::Write { rows, .. } => {
            let values: Vec<&str> = rows
                .iter()
                .map(|row| match &row[0] {
                    ResultCell::Value(Value::Str(value)) => value.as_str(),
                    other => panic!("expected updated string, got {other:?}"),
                })
                .collect();
            assert_eq!(values, ["A!", "B!"], "local source order must be stable");
        }
        other => panic!("expected write rows, got {other:?}"),
    }
    assert_eq!(db.open_read_txn_count(), 1);
    for (id, expected) in [(first, "A"), (second, "B")] {
        let node = held.node(id, db.database_id()).unwrap().unwrap();
        assert!(matches!(
            node.props.get(&name),
            Some(Value::Str(value)) if value == expected
        ));
    }
    drop(held);

    let halloween_src = "MATCH (n:Person) CREATE (:Person {name: 'copy'})";
    let halloween = dispatch_statement(db, halloween_src).unwrap();
    execute_dispatched_statement(
        halloween_src,
        halloween,
        &params,
        &governor,
        Caps::default(),
        QueryLogCtx::default(),
    )
    .unwrap();
    assert_eq!(
        db.node_count().unwrap(),
        4,
        "eager frontier must not rescan the two newly created Person nodes"
    );

    let before_failed = db.node_count().unwrap();
    let refused_src = "MATCH (n:Person) CREATE (:Copy) RETURN n";
    let refused = dispatch_statement(db, refused_src).unwrap();
    let failure = execute_dispatched_statement(
        refused_src,
        refused,
        &params,
        &governor,
        Caps {
            max_rows: 1,
            ..Caps::default()
        },
        QueryLogCtx::default(),
    )
    .unwrap_err();
    assert_eq!(failure.code, grax_core::ErrorCode::ResourceLimit);
    assert_eq!(db.node_count().unwrap(), before_failed);
    assert!(!db.write_txn_active());
    assert_eq!(db.open_read_txn_count(), 0);
    owned.close().unwrap();
}

#[test]
fn explicit_product_core_matches_the_convenience_entrypoint_and_keeps_local_setprop_local() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("core-convenience").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let person = write.intern_label("Person").unwrap();
    let name = write.intern_propkey("name").unwrap();
    let mut ada = PropMap::new();
    ada.insert(name, Value::Str("Ada".into()));
    write.create_node(vec![person], ada).unwrap();
    let mut second_ada = PropMap::new();
    second_ada.insert(name, Value::Str("Ada".into()));
    write.create_node(vec![person], second_ada).unwrap();
    write.commit().unwrap();

    let index_job = db.create_index(person, name).unwrap();
    loop {
        match db.run_index_job_segment(index_job, 64).unwrap() {
            SegmentOutcome::Completed => break,
            SegmentOutcome::Progressed => continue,
            SegmentOutcome::NoOp => panic!("index job stalled"),
        }
    }

    let parsed = parse_statement("MATCH (n:Person {name: 'Ada'}) RETURN n, n.name").unwrap();
    let snapshot = db.snapshot_read().unwrap();
    let explicit_prepared = prepare_statement_with_product(&parsed, &snapshot).unwrap();
    let explicit_topology = StoreProductTopology::new(snapshot);
    let explicit_catalog = RefCatalog::new(explicit_topology.read());
    let governor = MemoryGovernor::new(1 << 20);
    let params = HashMap::new();
    let explicit = execute_product(
        &explicit_prepared.physical,
        &explicit_prepared.scopes,
        explicit_topology.read(),
        &explicit_topology,
        &explicit_catalog,
        &params,
        db.database_id(),
        &governor,
        Caps::default(),
    )
    .unwrap();

    let convenience_read = db.snapshot_read().unwrap();
    let convenience_prepared = prepare_statement(&parsed, &convenience_read).unwrap();
    let convenience_topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let convenience_catalog = RefCatalog::new(convenience_topology.read());
    let convenience = execute(
        &convenience_prepared.physical,
        &convenience_prepared.scopes,
        &convenience_topology,
        &convenience_catalog,
        &params,
        db.database_id(),
        &governor,
        Caps::default(),
    )
    .unwrap();

    assert_eq!(
        format!("{:?}", explicit_prepared.physical),
        format!("{:?}", convenience_prepared.physical)
    );
    assert!(
        format!("{:?}", explicit_prepared.physical).contains("IndexSeekScan"),
        "the explicit product proof must activate PropIndex<R>"
    );
    assert_eq!(format!("{:?}", explicit), format!("{:?}", convenience));
    assert_eq!(explicit.rows.len(), 2);
    assert!(matches!(explicit.rows[0][0], ResultCell::Node(_)));
    assert!(matches!(
        &explicit.rows[0][1],
        ResultCell::Value(Value::Str(value)) if value == "Ada"
    ));

    let capped_snapshot = db.snapshot_read().unwrap();
    let capped_topology = StoreProductTopology::new(capped_snapshot);
    let capped_catalog = RefCatalog::new(capped_topology.read());
    let capped = execute_product(
        &explicit_prepared.physical,
        &explicit_prepared.scopes,
        capped_topology.read(),
        &capped_topology,
        &capped_catalog,
        &params,
        db.database_id(),
        &governor,
        Caps {
            max_rows: 1,
            ..Caps::default()
        },
    )
    .unwrap_err();
    assert!(matches!(
        capped,
        ExecError::Traverse(grax_traverse::TraverseError::Cap("max_rows"))
    ));

    let convenience_capped_topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let convenience_capped_catalog = RefCatalog::new(convenience_capped_topology.read());
    let convenience_capped = execute(
        &convenience_prepared.physical,
        &convenience_prepared.scopes,
        &convenience_capped_topology,
        &convenience_capped_catalog,
        &params,
        db.database_id(),
        &governor,
        Caps {
            max_rows: 1,
            ..Caps::default()
        },
    )
    .unwrap_err();
    assert_eq!(format!("{capped:?}"), format!("{convenience_capped:?}"));

    let parsed_write =
        parse_statement("MATCH (n:Person) SET n.name = 'Grace' RETURN n.name").unwrap();
    let write = db.begin_write().unwrap();
    let prepared_write = prepare_statement(&parsed_write, &write.local_read()).unwrap();
    let topology = StoreProductTopology::new(write.local_read());
    let catalog = write.catalog();
    let written = execute_write(
        &prepared_write.physical,
        &prepared_write.scopes,
        &topology,
        &catalog,
        &write,
        &params,
        db.database_id(),
        &governor,
        Caps::default(),
        None,
        None,
    )
    .unwrap();
    assert_eq!(written.rows.len(), 2);
    assert!(written.rows.iter().all(|row| matches!(
        &row[0],
        ResultCell::Value(Value::Str(value)) if value == "Grace"
    )));
    drop(catalog);
    drop(topology);
    write.rollback();
    drop(convenience_capped_topology);
    drop(capped_topology);
    drop(convenience_topology);
    drop(convenience_read);
    drop(explicit_topology);
    owned.close().unwrap();
}

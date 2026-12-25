//! Phase 3 slice 5 gates: `WriteTxn::ingest`'s `Batch::create_node`/`create_edge` must behave
//! identically to the existing unbatched `WriteTxn::create_node`/`create_edge` — same records,
//! adjacency, degree, `prop_index` maintenance, and poisoning contract — since it is a purely
//! additive path sharing the same validation/cost/poisoning logic, not a new set of semantics.
#![cfg(unix)]

use grax_core::{DatabaseId, EdgeId, LabelId, MemoryOwner, NodeId, PropKeyId, RelTypeId, Value};
use grax_storage::{
    order_key, Catalog, CatalogRow, Database, DictKind, IndexReadProduct, IndexState, JobKind,
    JobRecord, JobStatus, LocalRead, LocalTraversalReadProduct, QueryReadProduct, StorageError,
    TopologyReadProduct, TraversalScanProduct, WriteLimits, WriteTxn,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;

type Props = BTreeMap<PropKeyId, Value>;
type StoreRows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

fn build_via_loop(db: &Database, n: u64) -> (Vec<NodeId>, Vec<EdgeId>) {
    let w = db.begin_write().unwrap();
    let mut nodes = Vec::new();
    for i in 0..n {
        let mut props = Props::new();
        props.insert(PropKeyId(1), Value::Int(i as i64));
        nodes.push(w.create_node(vec![LabelId((i % 3) as u32)], props).unwrap());
    }
    let mut edges = Vec::new();
    for i in 0..n {
        let a = nodes[i as usize];
        let b = nodes[((i + 1) % n) as usize];
        let mut props = Props::new();
        props.insert(PropKeyId(2), Value::Str(format!("e{i}")));
        edges.push(
            w.create_edge(a, b, RelTypeId((i % 2) as u32), props)
                .unwrap(),
        );
    }
    w.commit().unwrap();
    (nodes, edges)
}

fn build_via_ingest(db: &Database, n: u64) -> (Vec<NodeId>, Vec<EdgeId>) {
    let w = db.begin_write().unwrap();
    let (nodes, edges) = w
        .ingest(|b| {
            let mut nodes = Vec::new();
            for i in 0..n {
                let mut props = Props::new();
                props.insert(PropKeyId(1), Value::Int(i as i64));
                nodes.push(b.create_node(vec![LabelId((i % 3) as u32)], props)?);
            }
            let mut edges = Vec::new();
            for i in 0..n {
                let a = nodes[i as usize];
                let dst = nodes[((i + 1) % n) as usize];
                let mut props = Props::new();
                props.insert(PropKeyId(2), Value::Str(format!("e{i}")));
                edges.push(b.create_edge(a, dst, RelTypeId((i % 2) as u32), props)?);
            }
            Ok((nodes, edges))
        })
        .unwrap();
    w.commit().unwrap();
    (nodes, edges)
}

#[test]
fn ingest_matches_unbatched_creation_exactly() {
    const N: u64 = 50;
    let loop_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("loop").unwrap());
    let ingest_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ingest").unwrap());
    let loop_owned =
        OwnedTemporaryDatabase::create(&loop_authority, |path| Database::create(path)).unwrap();
    let ingest_owned =
        OwnedTemporaryDatabase::create(&ingest_authority, |path| Database::create(path)).unwrap();
    let db_loop = loop_owned.handle();
    let db_ingest = ingest_owned.handle();

    let baseline_loop = db_loop.refused_writes_for_test();
    let baseline = db_ingest.refused_writes_for_test();
    let (nodes_loop, edges_loop) = build_via_loop(db_loop, N);
    let (nodes_ingest, edges_ingest) = build_via_ingest(db_ingest, N);
    assert_eq!(
        db_loop.refused_writes_for_test(),
        baseline_loop,
        "no write was refused during the unbatched build"
    );
    assert_eq!(
        db_ingest.refused_writes_for_test(),
        baseline,
        "no write was refused during the ingest"
    );

    assert_eq!(nodes_loop.len(), nodes_ingest.len());
    assert_eq!(edges_loop.len(), edges_ingest.len());
    assert_eq!(
        db_loop.node_count().unwrap(),
        db_ingest.node_count().unwrap()
    );
    assert_eq!(
        db_loop.edge_count().unwrap(),
        db_ingest.edge_count().unwrap()
    );

    for i in 0..N as usize {
        let a = db_loop.node(nodes_loop[i]).unwrap().unwrap();
        let b = db_ingest.node(nodes_ingest[i]).unwrap().unwrap();
        assert_eq!(format!("{:?}", a.labels), format!("{:?}", b.labels));
        assert_eq!(format!("{:?}", a.props), format!("{:?}", b.props));

        for dir in [0u8, 1u8] {
            for ty in [RelTypeId(0), RelTypeId(1)] {
                assert_eq!(
                    db_loop.degree(nodes_loop[i], dir, ty).unwrap(),
                    db_ingest.degree(nodes_ingest[i], dir, ty).unwrap(),
                    "node {i} dir {dir} ty {ty:?}"
                );
            }
        }
        let mut na = db_loop.out_neighbors(nodes_loop[i]).unwrap();
        let mut nb = db_ingest.out_neighbors(nodes_ingest[i]).unwrap();
        // Both databases are built from the identical deterministic op sequence, so ids allocate in
        // lockstep — compare the full `(edge, dst, type)` triples, not just the count, so a wrong
        // adjacency *value* (e.g. a src/dst swap in `batch_apply_create_edge`'s `out_adj`/`in_adj`
        // write) is caught, not only a count mismatch. This is the standing guard against the
        // batched orchestration silently diverging from the single-op path.
        na.sort_by_key(|(e, _, t)| (t.get(), e.get()));
        nb.sort_by_key(|(e, _, t)| (t.get(), e.get()));
        assert_eq!(na, nb, "node {i} out-neighbors (edge/dst/type)");

        // `IN_ADJ` is not touched by the coalescing change, but nothing previously diffed it either
        // — widen the oracle rather than leave it as the one adjacency table with no cross-path
        // equivalence proof at all.
        let mut ia = db_loop
            .snapshot_read()
            .unwrap()
            .in_cursor(nodes_loop[i].get(), None, None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let mut ib = db_ingest
            .snapshot_read()
            .unwrap()
            .in_cursor(nodes_ingest[i].get(), None, None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        ia.sort();
        ib.sort();
        assert_eq!(ia, ib, "node {i} in-neighbors (src/edge/type)");
    }

    for i in 0..N as usize {
        let ea = db_loop.edge(edges_loop[i]).unwrap().unwrap();
        let eb = db_ingest.edge(edges_ingest[i]).unwrap().unwrap();
        assert_eq!(ea.ty, eb.ty);
        assert_eq!(format!("{:?}", ea.props), format!("{:?}", eb.props));
    }

    // The counter families `EdgeCounterAccumulator` coalesces are checked against the unbatched
    // build. `STAT_RELTYPE_COUNT` remains coalesced; the max-degree bound is now independently
    // derived from the monotonic edge allocator and must still agree for identical histories.
    for ty in [RelTypeId(0), RelTypeId(1)] {
        assert_eq!(
            db_loop.reltype_count(ty).unwrap(),
            db_ingest.reltype_count(ty).unwrap(),
            "reltype_count ty {ty:?}"
        );
    }
    assert_eq!(
        db_loop.max_degree_upper_bound().unwrap(),
        db_ingest.max_degree_upper_bound().unwrap(),
        "max_degree_upper_bound"
    );

    loop_owned.close().unwrap();
    ingest_owned.close().unwrap();
}

/// A self-loop (`src == dst`) inside an `ingest` batch bumps the same per-direction `DEGREE` key
/// family and its `SELF_LOOP_DEGREE` correction in one call. This is the narrowest repeated-node
/// case and proves the coalesced degree/statistics counters still agree with the unbatched path.
#[test]
fn ingest_self_loop_matches_unbatched() {
    let loop_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("selfloop-loop").unwrap());
    let ingest_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("selfloop-ingest").unwrap(),
    );
    let loop_owned =
        OwnedTemporaryDatabase::create(&loop_authority, |path| Database::create(path)).unwrap();
    let ingest_owned =
        OwnedTemporaryDatabase::create(&ingest_authority, |path| Database::create(path)).unwrap();
    let db_loop = loop_owned.handle();
    let db_ingest = ingest_owned.handle();

    let w = db_loop.begin_write().unwrap();
    let a = w.create_node(vec![], Props::new()).unwrap();
    let b = w.create_node(vec![], Props::new()).unwrap();
    w.create_edge(a, a, RelTypeId(0), Props::new()).unwrap(); // self-loop
    w.create_edge(a, b, RelTypeId(0), Props::new()).unwrap();
    w.create_edge(b, a, RelTypeId(0), Props::new()).unwrap();
    w.commit().unwrap();

    let w = db_ingest.begin_write().unwrap();
    let (a2, b2) = w
        .ingest(|batch| {
            let a2 = batch.create_node(vec![], Props::new())?;
            let b2 = batch.create_node(vec![], Props::new())?;
            batch.create_edge(a2, a2, RelTypeId(0), Props::new())?;
            batch.create_edge(a2, b2, RelTypeId(0), Props::new())?;
            batch.create_edge(b2, a2, RelTypeId(0), Props::new())?;
            Ok((a2, b2))
        })
        .unwrap();
    w.commit().unwrap();

    for (n_loop, n_ingest, label) in [(a, a2, "a"), (b, b2, "b")] {
        assert_eq!(
            db_loop.degree(n_loop, 0, RelTypeId(0)).unwrap(),
            db_ingest.degree(n_ingest, 0, RelTypeId(0)).unwrap(),
            "{label} out-degree"
        );
        assert_eq!(
            db_loop.degree(n_loop, 1, RelTypeId(0)).unwrap(),
            db_ingest.degree(n_ingest, 1, RelTypeId(0)).unwrap(),
            "{label} in-degree"
        );
    }
    assert_eq!(
        db_loop.max_degree_upper_bound().unwrap(),
        db_ingest.max_degree_upper_bound().unwrap(),
        "max_degree_upper_bound with a self-loop present"
    );
    assert_eq!(
        db_loop.reltype_count(RelTypeId(0)).unwrap(),
        db_ingest.reltype_count(RelTypeId(0)).unwrap(),
    );

    loop_owned.close().unwrap();
    ingest_owned.close().unwrap();
}

/// Many edges within ONE `ingest` batch converging on the same destination node — the realistic
/// "hub" shape that motivates coalescing at all (a repeated key hit hundreds of times before its
/// single flush), exercised at a size that would have been an obvious correctness bug (wrong final
/// count, not just a performance regression) if the coalescing's arithmetic were wrong.
#[test]
fn ingest_hub_repeated_key_matches_unbatched() {
    const FANIN: u64 = 500;
    let loop_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("hub-loop").unwrap());
    let ingest_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("hub-ingest").unwrap());
    let loop_owned =
        OwnedTemporaryDatabase::create(&loop_authority, |path| Database::create(path)).unwrap();
    let ingest_owned =
        OwnedTemporaryDatabase::create(&ingest_authority, |path| Database::create(path)).unwrap();
    let db_loop = loop_owned.handle();
    let db_ingest = ingest_owned.handle();

    let w = db_loop.begin_write().unwrap();
    let hub = w.create_node(vec![], Props::new()).unwrap();
    for _ in 0..FANIN {
        let leaf = w.create_node(vec![], Props::new()).unwrap();
        w.create_edge(leaf, hub, RelTypeId(0), Props::new())
            .unwrap();
    }
    w.commit().unwrap();

    let w = db_ingest.begin_write().unwrap();
    let hub2 = w
        .ingest(|batch| {
            let hub2 = batch.create_node(vec![], Props::new())?;
            for _ in 0..FANIN {
                let leaf2 = batch.create_node(vec![], Props::new())?;
                batch.create_edge(leaf2, hub2, RelTypeId(0), Props::new())?;
            }
            Ok(hub2)
        })
        .unwrap();
    w.commit().unwrap();

    assert_eq!(
        db_loop.degree(hub, 1, RelTypeId(0)).unwrap(),
        FANIN,
        "sanity: unbatched hub in-degree"
    );
    assert_eq!(
        db_loop.degree(hub, 1, RelTypeId(0)).unwrap(),
        db_ingest.degree(hub2, 1, RelTypeId(0)).unwrap(),
        "hub in-degree after {FANIN} edges landing on the same DEGREE key in one batch"
    );
    assert_eq!(
        db_loop.max_degree_upper_bound().unwrap(),
        db_ingest.max_degree_upper_bound().unwrap(),
    );
    assert_eq!(
        db_loop.reltype_count(RelTypeId(0)).unwrap(),
        db_ingest.reltype_count(RelTypeId(0)).unwrap(),
    );

    loop_owned.close().unwrap();
    ingest_owned.close().unwrap();
}

/// The bug the independent review caught before this landed: `ingest()` does NOT roll back on an
/// ordinary (non-poisoning) closure error such as `MissingEndpoint` — the caller may still commit
/// whatever prefix of edges already succeeded, exactly as the unbatched `WriteTxn::create_edge`
/// path already allows. The deferred counter flush must therefore run for that successful prefix
/// EVEN THOUGH the closure itself returned `Err` — dropping it would leave a committed database
/// whose `DEGREE`/`STAT_RELTYPE_COUNT` counters silently disagree with its adjacency data.
#[test]
fn ingest_error_prefix_counters_flush_before_reporting_error() {
    let loop_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("errprefix-loop").unwrap());
    let ingest_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("errprefix-ingest").unwrap(),
    );
    let loop_owned =
        OwnedTemporaryDatabase::create(&loop_authority, |path| Database::create(path)).unwrap();
    let ingest_owned =
        OwnedTemporaryDatabase::create(&ingest_authority, |path| Database::create(path)).unwrap();
    let db_loop = loop_owned.handle();
    let db_ingest = ingest_owned.handle();

    // The reference: only the prefix that will succeed on the ingest side, built unbatched.
    let w = db_loop.begin_write().unwrap();
    let mut nodes = Vec::new();
    for _ in 0..10 {
        nodes.push(w.create_node(vec![], Props::new()).unwrap());
    }
    for i in 0..5u64 {
        w.create_edge(
            nodes[i as usize],
            nodes[(i + 1) as usize],
            RelTypeId(0),
            Props::new(),
        )
        .unwrap();
    }
    w.commit().unwrap();

    // The ingest side: create the same 10 nodes and the same first 5 edges, then attempt one edge
    // to a bogus `NodeId` that was never created — `MissingEndpoint`, which must NOT poison.
    let w = db_ingest.begin_write().unwrap();
    let result = w.ingest(|batch| {
        let mut nodes2 = Vec::new();
        for _ in 0..10 {
            nodes2.push(batch.create_node(vec![], Props::new())?);
        }
        for i in 0..5u64 {
            batch.create_edge(
                nodes2[i as usize],
                nodes2[(i + 1) as usize],
                RelTypeId(0),
                Props::new(),
            )?;
        }
        let bogus = NodeId(999_999);
        batch.create_edge(nodes2[5], bogus, RelTypeId(0), Props::new())?; // fails here
        Ok(nodes2)
    });
    assert!(
        matches!(result, Err(grax_storage::StorageError::MissingEndpoint(_))),
        "expected MissingEndpoint, got {result:?}"
    );

    // `MissingEndpoint` must not poison -- the caller can still commit the successful prefix,
    // exactly like the unbatched path's own documented contract.
    w.commit().unwrap();

    for (i, &node_loop) in nodes.iter().enumerate().take(10) {
        // ids allocate in lockstep (identical deterministic op sequence up to the failure point).
        let node_ingest = NodeId(node_loop.get());
        assert_eq!(
            db_loop.degree(node_loop, 0, RelTypeId(0)).unwrap(),
            db_ingest.degree(node_ingest, 0, RelTypeId(0)).unwrap(),
            "node {i} out-degree after a committed error-prefix batch"
        );
        assert_eq!(
            db_loop.degree(node_loop, 1, RelTypeId(0)).unwrap(),
            db_ingest.degree(node_ingest, 1, RelTypeId(0)).unwrap(),
            "node {i} in-degree after a committed error-prefix batch"
        );
    }
    assert_eq!(
        db_loop.reltype_count(RelTypeId(0)).unwrap(),
        db_ingest.reltype_count(RelTypeId(0)).unwrap(),
        "reltype_count must reflect exactly the 5 committed prefix edges, not 0 and not 6"
    );
    assert_eq!(
        db_loop.max_degree_upper_bound().unwrap(),
        db_ingest.max_degree_upper_bound().unwrap(),
    );

    loop_owned.close().unwrap();
    ingest_owned.close().unwrap();
}

#[test]
fn ingest_maintains_prop_index_like_unbatched() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("ingest-propindex").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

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
    w.commit().unwrap();

    let w = db.begin_write().unwrap();
    let node = w
        .ingest(|b| {
            let mut props = Props::new();
            props.insert(prop, Value::Int(99));
            b.create_node(vec![label], props)
        })
        .unwrap();
    w.commit().unwrap();

    let view = db.snapshot_read().unwrap();
    assert_eq!(
        view.index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        1
    );
    let seen: Vec<u64> = view
        .prop_index_cursor(
            std::ops::Bound::Included(
                grax_storage::tables::k_prop_index(
                    index_id.get(),
                    generation.get(),
                    &grax_storage::order_key::encode(&Value::Int(99)).unwrap(),
                    0,
                )
                .as_slice(),
            ),
            std::ops::Bound::Included(
                grax_storage::tables::k_prop_index(
                    index_id.get(),
                    generation.get(),
                    &grax_storage::order_key::encode(&Value::Int(99)).unwrap(),
                    u64::MAX,
                )
                .as_slice(),
            ),
            None,
        )
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(seen, vec![node.get()]);

    drop(view);
    owned.close().unwrap();
}

#[test]
fn ingest_same_value_entries_share_one_pending_distinct_value() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("ingest-propindex-pending-distinct").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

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
    w.commit().unwrap();

    let baseline = db.refused_writes_for_test();
    let w = db.begin_write().unwrap();
    w.ingest(|batch| {
        for _ in 0..2 {
            let mut props = Props::new();
            props.insert(prop, Value::Int(99));
            batch.create_node(vec![label], props)?;
        }
        Ok(())
    })
    .unwrap();
    w.commit().unwrap();
    assert_eq!(
        db.refused_writes_for_test(),
        baseline,
        "index maintenance during the ingest was not refused"
    );

    let view = db.snapshot_read().unwrap();
    assert_eq!(
        view.index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        2
    );
    assert_eq!(
        view.index_distinct_count(index_id.get(), generation.get())
            .unwrap(),
        1,
        "the second same-value insert must see the first pending batch entry"
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn ingest_online_unencodable_value_poisons_like_unbatched() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ingest-poison").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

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
    w.commit().unwrap();

    let w = db.begin_write().unwrap();
    let result = w.ingest(|b| {
        let earlier = b.create_node(vec![], Props::new())?;
        let mut bad_props = Props::new();
        bad_props.insert(prop, Value::List(vec![]));
        b.create_node(vec![label], bad_props)?;
        Ok(earlier)
    });
    assert!(matches!(
        result,
        Err(grax_storage::StorageError::IndexEncodingError { .. })
    ));

    // fail-fast across the ingest/single-op boundary too
    assert!(matches!(
        w.create_node(vec![], Props::new()),
        Err(grax_storage::StorageError::IndexEncodingError { .. })
    ));
    assert!(matches!(
        w.commit(),
        Err(grax_storage::StorageError::IndexEncodingError { .. })
    ));

    owned.close().unwrap();
}

#[test]
fn ingest_building_unencodable_value_fails_the_driving_create_job_too() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("ingest-building-job-sync").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    let job_id = w.next_index_job_id().unwrap();
    w.set_index_definition(label, prop, index_id, generation)
        .unwrap();
    w.set_index_job(
        job_id,
        &JobRecord {
            kind: JobKind::Create,
            index_id,
            generation,
            label,
            prop,
            status: JobStatus::Building,
            error: None,
            progress: None,
        },
    )
    .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Building,
            error: None,
            watermark: None,
            job_id: Some(job_id),
        },
    )
    .unwrap();
    w.commit().unwrap();

    let w = db.begin_write().unwrap();
    w.ingest(|b| {
        let mut bad_props = Props::new();
        bad_props.insert(prop, Value::List(vec![]));
        b.create_node(vec![label], bad_props)
    })
    .unwrap(); // Building -- the write goes through, only the generation/job are marked Failed.
               // The batched Building->Failed transition creates async reclaim work, so its commit must publish
               // exactly one post-commit scheduler wake — mirroring the unbatched path (Slice 02).
    let wakes_before = db.post_commit_wake_count();
    w.commit().unwrap();
    assert_eq!(
        db.post_commit_wake_count(),
        wakes_before + 1,
        "a batched (ingest) Building->Failed transition must publish exactly one post-commit wake"
    );

    let view = db.snapshot_read().unwrap();
    let row = view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(row.state, IndexState::Failed);

    let job = view.index_job(job_id.get()).unwrap().unwrap();
    assert_eq!(
        job.status,
        JobStatus::Failed,
        "the batch path must sync the driving create job too, matching the unbatched path"
    );
    assert_eq!(job.error, row.error);

    drop(view);
    owned.close().unwrap();
}

#[test]
fn ingest_reads_through_write_view_ryow() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ingest-ryow").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let w = db.begin_write().unwrap();
    let node = w
        .ingest(|b| b.create_node(vec![LabelId(1)], Props::new()))
        .unwrap();
    let view = w.local_read();
    assert!(
        view.node(node, db.database_id()).unwrap().is_some(),
        "an uncommitted ingest create must be visible to a read over the same write-view"
    );
    w.commit().unwrap();

    owned.close().unwrap();
}

/// The documented boundary on `WriteTxn::ingest`/`local_read` (`db.rs`): reading locally from a
/// `WriteTxn` captured *inside its own `ingest` closure* (legal Rust: `ingest` takes `&self`, so the
/// closure can hold another `&WriteTxn` to the same transaction — `Batch` itself exposes no read
/// methods at all, so this is the only way to reach this) does NOT silently return stale/torn
/// counter data. It fails LOUDLY, immediately, with the typed, documented
/// `StorageError::BulkIngestActive` — a deliberate Grax product policy now, not an
/// incidental backend table-open conflict (that engine-message assertion is exactly what this test used
/// to make, and is no longer relied on).
#[test]
fn ingest_captured_read_view_during_batch_fails_with_typed_policy_not_silently_stale() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("ingest-captured-view").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let w = db.begin_write().unwrap();
    let mut mid_batch_read_result = None;
    let (a, b) = w
        .ingest(|batch| {
            let a = batch.create_node(vec![], Props::new())?;
            let b = batch.create_node(vec![], Props::new())?;
            batch.create_edge(a, b, RelTypeId(0), Props::new())?;
            // Capture `w` from the enclosing scope, NOT `batch`.
            mid_batch_read_result = Some(w.local_read().degree(a.get(), 0, Some(0)));
            Ok((a, b))
        })
        .unwrap();

    assert!(
        matches!(
            mid_batch_read_result,
            Some(Err(StorageError::BulkIngestActive))
        ),
        "expected a typed BulkIngestActive failure, not silent success: {mid_batch_read_result:?}"
    );

    // Once `ingest()` has returned, the borrowing batch has closed and the deferred flush happened --
    // a `local_read()` now succeeds and sees the fully-flushed, fully-current counters.
    assert_eq!(w.local_read().degree(a.get(), 0, Some(0)).unwrap(), 1);
    assert_eq!(w.local_read().degree(b.get(), 1, Some(0)).unwrap(), 1);
    w.commit().unwrap();

    owned.close().unwrap();
}

/// `max_degree_upper_bound` must account for edges that existed BEFORE an `ingest` batch, not just
/// the batch's own contribution. Every OTHER `ingest`-vs-unbatched equivalence test in this file
/// builds both sides from a fresh, empty database, so nothing there distinguishes "this batch's
/// edges" from "all edges ever"; this test starts a node's degree at a real nonzero value via an
/// UNBATCHED create first, so a bound derived only from the batch would be visibly too low.
///
/// Originally this asserted exact values (200, then 205), guarding a specific historical bug:
/// computing the bound from a batch's delta alone rather than each node's `stored_total + delta`.
/// That bug class is now structurally impossible — `NODE_TOTAL_DEGREE` and the accumulator's
/// per-node delta map are both gone, and the bound is
/// derived from the monotonic `M_EDGES_CREATED` instead. So this asserts the contract that actually
/// survives and is actually promised (`QueryReadProduct::max_degree_upper_bound`, `prop_oracle.rs`): the
/// value is an upper BOUND on the true max total degree, never an exact figure, and it does reflect
/// pre-batch edges. Exact-value equivalence between the batched and unbatched paths is separately
/// and better covered by `ingest_matches_unbatched_creation_exactly`.
#[test]
fn ingest_max_degree_upper_bound_reflects_pre_existing_edges_not_just_the_batch() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("ingest-max-degree-preexisting").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    // Unbatched: give `hub` 200 pre-existing out-edges before any `ingest` batch ever runs.
    let w = db.begin_write().unwrap();
    let hub = w.create_node(vec![], Props::new()).unwrap();
    for _ in 0..200 {
        let leaf = w.create_node(vec![], Props::new()).unwrap();
        w.create_edge(hub, leaf, RelTypeId(0), Props::new())
            .unwrap();
    }
    w.commit().unwrap();
    let before_batch = db.max_degree_upper_bound().unwrap();
    assert!(
        before_batch >= 200,
        "bound {before_batch} must cover hub's true total degree of 200 before any batch"
    );

    // A SEPARATE ingest batch adds 5 more out-edges from `hub`: a small delta on top of a large
    // pre-existing degree. hub's true total degree is now 205.
    let w = db.begin_write().unwrap();
    w.ingest(|batch| {
        for _ in 0..5 {
            let leaf = batch.create_node(vec![], Props::new())?;
            batch.create_edge(hub, leaf, RelTypeId(0), Props::new())?;
        }
        Ok(())
    })
    .unwrap();
    w.commit().unwrap();

    let after_batch = db.max_degree_upper_bound().unwrap();
    assert!(
        after_batch >= 205,
        "bound {after_batch} must cover hub's true total degree of 205 (200 pre-existing + 5 from \
         the batch) -- a bound derived only from the batch's own 5 edges would fail here"
    );
    assert!(
        after_batch > before_batch,
        "the batch's edges must move the bound ({before_batch} -> {after_batch})"
    );

    owned.close().unwrap();
}

#[test]
fn ingest_over_existing_state_matches_unbatched_after_immediate_commit_and_reopen() {
    let loop_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("existing-loop").unwrap());
    let batch_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("existing-batch").unwrap());
    let loop_owned =
        OwnedTemporaryDatabase::create(&loop_authority, |path| Database::create(path)).unwrap();
    let batch_owned =
        OwnedTemporaryDatabase::create(&batch_authority, |path| Database::create(path)).unwrap();
    let db_loop = loop_owned.handle();
    let db_batch = batch_owned.handle();

    fn seed(db: &Database) -> (NodeId, NodeId) {
        let w = db.begin_write().unwrap();
        let a = w
            .create_node(
                vec![LabelId(7)],
                Props::from([(PropKeyId(1), Value::Int(10))]),
            )
            .unwrap();
        let b = w.create_node(vec![LabelId(8)], Props::new()).unwrap();
        w.create_edge(a, b, RelTypeId(3), Props::new()).unwrap();
        w.commit().unwrap();
        (a, b)
    }

    let (loop_a, loop_b) = seed(db_loop);
    let (batch_a, batch_b) = seed(db_batch);

    let w = db_loop.begin_write().unwrap();
    let loop_c = w
        .create_node(
            vec![LabelId(7)],
            Props::from([(PropKeyId(1), Value::Int(20))]),
        )
        .unwrap();
    let loop_edge = w
        .create_edge(loop_b, loop_c, RelTypeId(3), Props::new())
        .unwrap();
    let loop_seq = w.commit().unwrap();

    let w = db_batch.begin_write().unwrap();
    let (batch_c, batch_edge) = w
        .ingest(|batch| {
            let c = batch.create_node(
                vec![LabelId(7)],
                Props::from([(PropKeyId(1), Value::Int(20))]),
            )?;
            let edge = batch.create_edge(batch_b, c, RelTypeId(3), Props::new())?;
            Ok((c, edge))
        })
        .unwrap();
    let batch_seq = w.commit().unwrap();
    assert_eq!(loop_seq, batch_seq);

    drop(loop_owned);
    drop(batch_owned);
    let loop_owned =
        OwnedTemporaryDatabase::create(&loop_authority, |path| Database::open(path)).unwrap();
    let batch_owned =
        OwnedTemporaryDatabase::create(&batch_authority, |path| Database::open(path)).unwrap();
    let db_loop = loop_owned.handle();
    let db_batch = batch_owned.handle();

    assert_eq!(
        db_loop.commit_seq().unwrap(),
        db_batch.commit_seq().unwrap()
    );
    assert_eq!(
        db_loop.node_count().unwrap(),
        db_batch.node_count().unwrap()
    );
    assert_eq!(
        db_loop.edge_count().unwrap(),
        db_batch.edge_count().unwrap()
    );
    assert_eq!(
        db_loop.reltype_count(RelTypeId(3)).unwrap(),
        db_batch.reltype_count(RelTypeId(3)).unwrap()
    );
    for (left, right) in [(loop_a, batch_a), (loop_b, batch_b), (loop_c, batch_c)] {
        let left_node = db_loop.node(left).unwrap().unwrap();
        let right_node = db_batch.node(right).unwrap().unwrap();
        assert_eq!(left_node.labels, right_node.labels);
        assert_eq!(
            format!("{:?}", left_node.props),
            format!("{:?}", right_node.props)
        );
        for dir in [0, 1] {
            assert_eq!(
                db_loop.degree(left, dir, RelTypeId(3)).unwrap(),
                db_batch.degree(right, dir, RelTypeId(3)).unwrap()
            );
        }
    }
    let left_edge = db_loop.edge(loop_edge).unwrap().unwrap();
    let right_edge = db_batch.edge(batch_edge).unwrap().unwrap();
    assert_eq!(left_edge.ty, right_edge.ty);
    assert_eq!(
        format!("{:?}", left_edge.props),
        format!("{:?}", right_edge.props)
    );

    loop_owned.close().unwrap();
    batch_owned.close().unwrap();
}

#[test]
fn ingest_explicit_and_drop_rollback_persist_no_batch_state() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("rollback").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let baseline_seq = db.commit_seq().unwrap();

    let w = db.begin_write().unwrap();
    let explicit = w
        .ingest(|batch| {
            let a = batch.create_node(vec![], Props::new())?;
            let b = batch.create_node(vec![], Props::new())?;
            let edge = batch.create_edge(a, b, RelTypeId(4), Props::new())?;
            Ok((a, b, edge))
        })
        .unwrap();
    w.rollback();
    assert_eq!(db.commit_seq().unwrap(), baseline_seq);
    assert!(db.node(explicit.0).unwrap().is_none());
    assert!(db.node(explicit.1).unwrap().is_none());
    assert!(db.edge(explicit.2).unwrap().is_none());

    let w = db.begin_write().unwrap();
    let dropped = w
        .ingest(|batch| {
            let a = batch.create_node(vec![], Props::new())?;
            let b = batch.create_node(vec![], Props::new())?;
            let edge = batch.create_edge(a, b, RelTypeId(4), Props::new())?;
            Ok((a, b, edge))
        })
        .unwrap();
    drop(w);
    assert_eq!(db.commit_seq().unwrap(), baseline_seq);
    assert!(db.node(dropped.0).unwrap().is_none());
    assert!(db.node(dropped.1).unwrap().is_none());
    assert!(db.edge(dropped.2).unwrap().is_none());

    drop(owned);
    let reopened = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let db = reopened.handle();
    assert_eq!(db.commit_seq().unwrap(), baseline_seq);
    assert_eq!(db.node_count().unwrap(), 0);
    assert_eq!(db.edge_count().unwrap(), 0);
    reopened.close().unwrap();
}

#[test]
fn ingest_unwind_and_write_limit_poison_roll_back_every_prefix() {
    let unwind_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("unwind-poison").unwrap());
    let unwind_owned =
        OwnedTemporaryDatabase::create(&unwind_authority, |path| Database::create(path)).unwrap();
    let db = unwind_owned.handle();
    let w = db.begin_write().unwrap();
    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _: Result<(), StorageError> = w.ingest(|batch| {
            batch.create_node(vec![], Props::new())?;
            panic!("intentional ingest unwind");
        });
    }));
    assert!(unwind.is_err());
    assert!(
        w.commit().is_err(),
        "unwind must leave the transaction rollback-only"
    );
    assert_eq!(db.node_count().unwrap(), 0);
    unwind_owned.close().unwrap();

    let limit_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("limit-poison").unwrap());
    let limits = WriteLimits {
        max_write_mutations: 4,
        ..WriteLimits::default()
    };
    let limit_owned = OwnedTemporaryDatabase::create(&limit_authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap();
    let db = limit_owned.handle();
    let w = db.begin_write().unwrap();
    let result = w.ingest(|batch| {
        batch.create_node(vec![], Props::new())?;
        batch.create_node(vec![], Props::new())?;
        batch.create_node(vec![], Props::new())?;
        Ok(())
    });
    assert!(matches!(result, Err(StorageError::WriteTooLarge { .. })));
    assert!(matches!(
        w.commit(),
        Err(StorageError::WriteTooLarge { .. })
    ));
    assert_eq!(db.node_count().unwrap(), 0);

    limit_owned.close().unwrap();
}

/// A nested `ingest()` call -- reached the same
/// way `local_read()`'s own doc comment documents (a closure that captures a second `&WriteTxn` from
/// the enclosing scope, legal Rust since `ingest` only borrows `&self`) -- is rejected with a typed
/// `BulkIngestActive` error *before* any inner batch work runs, and the outer ingest is undisturbed:
/// it keeps mutating and flushes its counters under its original rules once the nested attempts are
/// rejected.
#[test]
fn ingest_nested_call_is_rejected_before_inner_batch_and_outer_completes_normally() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("ingest-nested-reject").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let w = db.begin_write().unwrap();
    let mut inner_ran = false;
    let (a, b) = w
        .ingest(|batch| {
            let a = batch.create_node(vec![], Props::new())?;
            let b = batch.create_node(vec![], Props::new())?;
            batch.create_edge(a, b, RelTypeId(0), Props::new())?;

            // First nested attempt: rejected before its closure ever runs.
            let nested = w.ingest(|_inner_batch| {
                inner_ran = true;
                Ok(())
            });
            assert!(
                matches!(nested, Err(StorageError::BulkIngestActive)),
                "expected BulkIngestActive, got {nested:?}"
            );
            assert!(!inner_ran, "nested closure must never run");

            // Repeated nested attempt: still rejected, not just the first time.
            let nested_again = w.ingest(|_inner_batch| {
                inner_ran = true;
                Ok(())
            });
            assert!(
                matches!(nested_again, Err(StorageError::BulkIngestActive)),
                "expected BulkIngestActive again, got {nested_again:?}"
            );
            assert!(!inner_ran, "repeated nested closure must never run either");

            Ok((a, b))
        })
        .unwrap();

    // The outer ingest completed normally and flushed under its original rules.
    assert_eq!(w.local_read().degree(a.get(), 0, Some(0)).unwrap(), 1);
    assert_eq!(w.local_read().degree(b.get(), 1, Some(0)).unwrap(), 1);
    w.commit().unwrap();

    owned.close().unwrap();
}

/// The active-ingest interval clears after a successful `ingest()` call, after
/// an ordinary (non-poisoning) closure error, and remains clear afterward -- three sequential,
/// non-nested `ingest()` calls on the same live `WriteTxn` must all succeed.
#[test]
fn ingest_success_then_ordinary_error_then_success_all_clear_the_interval() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("ingest-interval-clears").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();

    // (a) success
    let (a, b) = w
        .ingest(|batch| {
            let a = batch.create_node(vec![], Props::new())?;
            let b = batch.create_node(vec![], Props::new())?;
            batch.create_edge(a, b, RelTypeId(0), Props::new())?;
            Ok((a, b))
        })
        .unwrap();

    // (b) ordinary error -- MissingEndpoint is refused before any structural write, never poisons.
    let bogus = NodeId(999_999);
    let ordinary_err = w.ingest(|batch| {
        batch.create_edge(bogus, a, RelTypeId(0), Props::new())?;
        Ok(())
    });
    assert!(
        matches!(
            ordinary_err,
            Err(StorageError::MissingEndpoint(NodeId(999_999)))
        ),
        "expected an ordinary MissingEndpoint, got {ordinary_err:?}"
    );

    // (c) success again -- neither (a)'s success nor (b)'s ordinary error left the interval stuck.
    let c = w
        .ingest(|batch| {
            let c = batch.create_node(vec![], Props::new())?;
            batch.create_edge(a, c, RelTypeId(1), Props::new())?;
            Ok(c)
        })
        .unwrap();

    assert_eq!(w.local_read().degree(a.get(), 0, Some(0)).unwrap(), 1);
    assert_eq!(w.local_read().degree(a.get(), 0, Some(1)).unwrap(), 1);
    assert_eq!(w.local_read().degree(b.get(), 1, Some(0)).unwrap(), 1);
    assert_eq!(w.local_read().degree(c.get(), 1, Some(1)).unwrap(), 1);
    w.commit().unwrap();

    owned.close().unwrap();
}

/// After a panic unwinds through `ingest()` and is caught above while the same
/// `WriteTxn` is retained, the active-ingest interval still clears -- but this must not suppress the
/// established rollback-only response to the resulting incomplete deferred-counter flush. A second
/// `ingest()` call on the same (now poisoned) `WriteTxn` must report the pre-existing poison error,
/// not `BulkIngestActive` -- which is only guaranteed because the active-ingest check runs *before*
/// the poison check (see `WriteTxn::ingest`'s own comment): a stuck-`true` flag would otherwise be
/// masked by the poison check and never surface.
#[test]
fn ingest_unwind_then_reingest_reports_poison_not_active_guard() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("ingest-unwind-then-reingest").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();

    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _: Result<(), StorageError> = w.ingest(|batch| {
            batch.create_node(vec![], Props::new())?;
            panic!("intentional ingest unwind");
        });
    }));
    assert!(unwind.is_err());

    let reingest = w.ingest(|batch| {
        batch.create_node(vec![], Props::new())?;
        Ok(())
    });
    assert!(
        matches!(
            reingest,
            Err(StorageError::CounterOverflow(
                "ingest closure unwound before its deferred counters were flushed"
            ))
        ),
        "expected the pre-existing poison error, not BulkIngestActive: {reingest:?}"
    );
    assert!(matches!(
        w.commit(),
        Err(StorageError::CounterOverflow(
            "ingest closure unwound before its deferred counters were flushed"
        ))
    ));
    assert_eq!(db.node_count().unwrap(), 0);

    owned.close().unwrap();
}

/// Every `LocalRead` operation -- across point, statistic, dictionary/job,
/// index, topology, traversal, and query entry points -- is rejected with the typed
/// `BulkIngestActive` error while its originating transaction is actively bulk-ingesting,
/// regardless of whether the handle was constructed before or during that interval. Once the
/// interval ends, the same handle's operations succeed normally again -- construction time truly
/// does not matter in either direction.
#[test]
fn local_read_every_operation_matrix_rejects_during_active_ingest_regardless_of_construction_time()
{
    fn assert_every_operation_rejected(
        local: &LocalRead<'_>,
        seed_a: NodeId,
        seed_b: NodeId,
        seed_edge: EdgeId,
    ) {
        // point
        assert!(matches!(
            local.node(seed_a, DatabaseId(0)),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.edge(seed_edge, DatabaseId(0)),
            Err(StorageError::BulkIngestActive)
        ));
        // statistic
        assert!(matches!(
            local.node_count(),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.edge_count(),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.label_cardinality(LabelId(0)),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.reltype_count(RelTypeId(0)),
            Err(StorageError::BulkIngestActive)
        ));
        // dictionary / job
        assert!(matches!(
            local.dict_id_raw(DictKind::Label, "does-not-matter"),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.dict_name_raw(DictKind::Label, 0),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.index_job(0),
            Err(StorageError::BulkIngestActive)
        ));
        // topology
        assert!(matches!(
            local.out_cursor(seed_a.get(), None, None),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.in_cursor(seed_a.get(), None, None),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.pair(seed_a.get(), seed_b.get(), None, true),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.degree(seed_a.get(), 0, None),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.self_loop_degree(seed_a.get(), None),
            Err(StorageError::BulkIngestActive)
        ));
        // index
        assert!(matches!(
            local.label_cursor(0, None),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.index_definition(0, 0),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.index_catalog(0, 0),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.index_entry_count(0, 0),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.index_distinct_count(0, 0),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.prop_index_cursor(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded, None),
            Err(StorageError::BulkIngestActive)
        ));
        // traversal
        assert!(matches!(
            local.all_nodes_cursor(None),
            Err(StorageError::BulkIngestActive)
        ));
        // query
        assert!(matches!(
            local.peek_node_extra_bytes(seed_a, DatabaseId(0)),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.peek_edge_extra_bytes(seed_edge, DatabaseId(0)),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            local.max_degree_upper_bound(),
            Err(StorageError::BulkIngestActive)
        ));

        // Sealed-capability trait dispatch, fully qualified: ordinary method-call syntax always
        // resolves to the inherent method first (Rust's inherent-shadows-trait rule), so these
        // methods' *trait* surface -- not just what it happens to delegate to today -- needs its
        // own proof.
        assert!(matches!(
            LocalTraversalReadProduct::node(local, seed_a, DatabaseId(0)),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            LocalTraversalReadProduct::edge(local, seed_edge, DatabaseId(0)),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            QueryReadProduct::node(local, seed_a, DatabaseId(0)),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            QueryReadProduct::edge(local, seed_edge, DatabaseId(0)),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            QueryReadProduct::node_count(local),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            QueryReadProduct::edge_count(local),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            QueryReadProduct::label_cardinality(local, LabelId(0)),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            QueryReadProduct::reltype_count(local, RelTypeId(0)),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            QueryReadProduct::dict_id_raw(local, DictKind::Label, "does-not-matter"),
            Err(StorageError::BulkIngestActive)
        ));
        assert!(matches!(
            QueryReadProduct::dict_name_raw(local, DictKind::Label, 0),
            Err(StorageError::BulkIngestActive)
        ));
    }

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("local-read-operation-matrix").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    // Seed a small graph via an ordinary unbatched write, then start the real test transaction.
    let w0 = db.begin_write().unwrap();
    let seed_a = w0.create_node(vec![LabelId(0)], Props::new()).unwrap();
    let seed_b = w0.create_node(vec![LabelId(0)], Props::new()).unwrap();
    let seed_edge = w0
        .create_edge(seed_a, seed_b, RelTypeId(0), Props::new())
        .unwrap();
    w0.commit().unwrap();

    let w = db.begin_write().unwrap();
    let pre = w.local_read(); // constructed BEFORE the interval starts

    w.ingest(|batch| {
        batch.create_node(vec![], Props::new())?;
        let during = w.local_read(); // constructed DURING the active interval

        assert_every_operation_rejected(&pre, seed_a, seed_b, seed_edge);
        assert_every_operation_rejected(&during, seed_a, seed_b, seed_edge);

        Ok(())
    })
    .unwrap();

    // Once the interval ends, the SAME `pre` handle succeeds normally again -- representative
    // point/statistic/topology/traversal checks (the full before/after/post-flush counter-value
    // proof is Pass 1's `ingest_success_then_ordinary_error_then_success_all_clear_the_interval`
    // and the pre-existing `ingest_reads_through_write_view_ryow`/
    // `ingest_error_prefix_counters_flush_before_reporting_error`, not duplicated here).
    assert!(pre.node(seed_a, DatabaseId(0)).unwrap().is_some());
    assert_eq!(pre.node_count().unwrap(), 3); // seed_a, seed_b, plus the one created inside ingest
    assert_eq!(pre.degree(seed_a.get(), 0, Some(0)).unwrap(), 1);
    assert!(pre.all_nodes_cursor(None).unwrap().next().is_some());
    w.commit().unwrap();

    owned.close().unwrap();
}

/// Clearing the active-ingest interval must never be read as "safe to read this
/// transaction's state" once a caught unwind has left deferred degree/relationship-statistic
/// counters incomplete. `create_edge` writes the edge record and adjacency *before* the panic;
/// the counters that should have landed alongside it never do, because the panic skips the
/// unconditional flush entirely. A `LocalRead` handle -- including one constructed *before* the
/// unwind ever happened -- must not be able to observe that torn edge-exists/counters-stale view:
/// every operation is uniformly and permanently rejected for the rest of this transaction's life,
/// with the same typed error `commit()` already reports, not `BulkIngestActive` (the active
/// interval itself has correctly cleared by this point -- this is a separate, permanent rejection).
#[test]
fn local_read_rejects_torn_edge_view_after_caught_unwind_leaves_counters_incomplete() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("local-read-torn-after-unwind").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let a = w.create_node(vec![], Props::new()).unwrap();
    let b = w.create_node(vec![], Props::new()).unwrap();

    let pre = w.local_read(); // constructed BEFORE the unwind ever happens

    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _: Result<(), StorageError> = w.ingest(|batch| {
            batch.create_edge(a, b, RelTypeId(0), Props::new())?;
            panic!("intentional unwind after structural edge write, before counter flush");
        });
    }));
    assert!(unwind.is_err());

    assert!(
        matches!(
            pre.node(a, DatabaseId(0)),
            Err(StorageError::CounterOverflow(
                "ingest closure unwound before its deferred counters were flushed"
            ))
        ),
        "a pre-existing handle must not observe any state on a transaction with incomplete counters"
    );
    assert!(matches!(
        pre.degree(a.get(), 0, Some(0)),
        Err(StorageError::CounterOverflow(
            "ingest closure unwound before its deferred counters were flushed"
        ))
    ));

    // A handle obtained AFTER the unwind is equally, permanently rejected -- construction time
    // still does not matter, and this is a separate rejection from `BulkIngestActive` (the active
    // interval itself correctly cleared).
    let after = w.local_read();
    assert!(matches!(
        after.degree(a.get(), 0, Some(0)),
        Err(StorageError::CounterOverflow(
            "ingest closure unwound before its deferred counters were flushed"
        ))
    ));

    assert!(matches!(
        w.commit(),
        Err(StorageError::CounterOverflow(
            "ingest closure unwound before its deferred counters were flushed"
        ))
    ));

    owned.close().unwrap();
}

/// The same permanent read-rejection must also cover the *other* counter-poisoning
/// path -- one that never touches `EdgeCounterAccumulator::flushed` at all. The failed edge
/// creation poisons directly (bypassing `Batch::drop`'s flush-based backstop entirely) when a coalesced
/// counter bump's governed-memory charge is refused *mid-call*, strictly after that edge's
/// structural writes (record + adjacency) already landed in the uncommitted transaction. The
/// resulting `ingest()` call returns an ordinary `Err` (no panic, no unwind) and its own flush
/// still succeeds (there is nothing left in the accumulator for this edge to flush) -- so a naive
/// "was the flush incomplete" check would miss this torn view entirely.
#[test]
fn local_read_rejects_torn_edge_view_after_mid_create_edge_counter_poisoning() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("local-read-torn-after-resource-poison").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let a = w.create_node(vec![], Props::new()).unwrap();
    let b = w.create_node(vec![], Props::new()).unwrap();

    let pre = w.local_read(); // constructed before the poisoning create_edge call

    // Exhaust the governor so the accumulator's very first `charge_new_key` call (inside
    // `create_edge`'s degree bump, strictly after this edge's structural writes already landed)
    // is refused with `Resource`, deterministically -- same technique as
    // `index_job_projection_refuses_when_the_governor_is_exhausted` (phase5_ddl.rs).
    let governor = db.governor().clone();
    let headroom = governor
        .cap()
        .saturating_sub(governor.in_use())
        .saturating_sub(1);
    let _hog = governor.try_reserve(MemoryOwner::Query, headroom).unwrap();
    let _tight = governor.try_reserve(MemoryOwner::Query, 1).unwrap();

    let result = w.ingest(|batch| batch.create_edge(a, b, RelTypeId(0), Props::new()));
    assert!(
        matches!(result, Err(StorageError::Resource(_))),
        "expected a Resource refusal mid-create_edge, got {result:?}"
    );

    // The edge structurally exists; its degree contribution never landed. `pre` -- constructed
    // BEFORE this call ever happened -- must not observe that torn view.
    assert!(matches!(
        pre.node(a, DatabaseId(0)),
        Err(StorageError::Resource(_))
    ));
    assert!(matches!(
        pre.degree(a.get(), 0, Some(0)),
        Err(StorageError::Resource(_))
    ));

    // A handle obtained AFTER the poisoning call is equally, permanently rejected.
    let after = w.local_read();
    assert!(matches!(
        after.degree(a.get(), 0, Some(0)),
        Err(StorageError::Resource(_))
    ));
    assert!(matches!(w.commit(), Err(StorageError::Resource(_))));

    owned.close().unwrap();
}

fn fresh(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
}

/// A batch's edge counters are not in the store until it ends, so a delete inside the closure
/// would lower counters that are not there yet.
#[test]
fn deleting_an_edge_inside_an_ingest_closure_is_refused_and_leaves_the_counters_true() {
    for (tag, detach) in [("ingest-delete", false), ("ingest-detach", true)] {
        let owned = fresh(tag);
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let refused = w
            .ingest(|batch| {
                let a = batch.create_node(vec![], Props::new())?;
                let b = batch.create_node(vec![], Props::new())?;
                let edge = batch.create_edge(a, b, RelTypeId(0), Props::new())?;
                Ok(match detach {
                    true => w.detach_delete(a),
                    false => w.delete_edge(edge),
                })
            })
            .unwrap();
        w.commit().unwrap();

        db.verify_consistency_for_test()
            .unwrap_or_else(|error| panic!("{tag}: {error}"));
        assert!(
            matches!(refused, Err(StorageError::BulkIngestActive)),
            "{tag}: {refused:?}"
        );
        owned.close().unwrap();
    }
}

type AddEdge<'a> = dyn FnMut(NodeId, NodeId) -> Result<EdgeId, StorageError> + 'a;

/// Every write a transaction still takes while a batch is open, beside edges added by `add_edge`
/// between the same nodes. `nodes` are committed, the last one with no edge, and `edge` is one of
/// theirs.
fn writes_beside_a_batch(
    w: &WriteTxn<'_>,
    add_edge: &mut AddEdge<'_>,
    nodes: [NodeId; 3],
    edge: EdgeId,
) -> Result<(), StorageError> {
    let [a, b, lone] = nodes;
    let (label, prop, ty) = (LabelId(1), PropKeyId(1), RelTypeId(0));
    add_edge(a, b)?;
    add_edge(a, a)?;
    w.create_edge(a, b, ty, Props::new())?;
    w.create_edge(b, b, ty, Props::new())?;
    let made = w.create_node(vec![label], Props::from([(prop, Value::Int(7))]))?;
    add_edge(made, a)?;
    assert!(matches!(
        w.delete_node(made),
        Err(StorageError::NodeHasEdges(_))
    ));
    w.delete_node(lone)?;
    w.add_label(a, LabelId(2))?;
    w.remove_label(b, label)?;
    w.set_node_prop(a, prop, Value::Int(9))?;
    w.remove_node_prop(b, prop)?;
    w.set_edge_prop(edge, prop, Value::Int(3))?;
    w.set_edge_prop(edge, PropKeyId(2), Value::Int(4))?;
    w.remove_edge_prop(edge, PropKeyId(2))?;

    let index = w.next_index_id()?;
    let generation = w.next_generation(index)?;
    let job = w.next_index_job_id()?;
    w.set_index_definition(label, prop, index, generation)?;
    let row = CatalogRow {
        state: IndexState::Building,
        error: None,
        watermark: None,
        job_id: Some(job),
    };
    w.set_index_catalog(index, generation, &row)?;
    let record = JobRecord {
        kind: JobKind::Create,
        index_id: index,
        generation,
        label,
        prop,
        status: JobStatus::Building,
        error: None,
        progress: None,
    };
    w.set_index_job(job, &record)?;
    let key = order_key::encode(&Value::Int(9)).unwrap();
    w.prop_index_insert(index, generation, &key, a)?;
    w.prop_index_insert(index, generation, &key, b)?;
    w.prop_index_remove(index, generation, &key, b)?;
    assert!(!w.is_poisoned());
    assert!(w.mutation_progress().0 > 0);
    Ok(())
}

/// The rows of a store after `writes_beside_a_batch`, run inside an ingest closure or outside one.
fn rows_after_writes(tag: &str, inside: bool) -> StoreRows {
    let owned = fresh(tag);
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let props = Props::from([(PropKeyId(1), Value::Int(1))]);
    let nodes = [(); 3].map(|()| w.create_node(vec![LabelId(1)], props.clone()).unwrap());
    let edge = w
        .create_edge(nodes[0], nodes[1], RelTypeId(0), Props::new())
        .unwrap();
    w.commit().unwrap();

    let w = db.begin_write().unwrap();
    let ty = RelTypeId(0);
    if inside {
        w.ingest(|batch| {
            let mut add = |a, b| batch.create_edge(a, b, ty, Props::new());
            writes_beside_a_batch(&w, &mut add, nodes, edge)
        })
        .unwrap();
    } else {
        let mut add = |a, b| w.create_edge(a, b, ty, Props::new());
        writes_beside_a_batch(&w, &mut add, nodes, edge).unwrap();
    }
    w.commit().unwrap();
    db.verify_consistency_for_test()
        .unwrap_or_else(|error| panic!("{tag}: {error}"));

    let mut rows = db.store_rows_for_test().unwrap();
    // The store's own id differs from one store to the next.
    for (family, family_rows) in &mut rows {
        if *family == "meta" {
            family_rows.retain(|(key, _)| key != b"uuid");
        }
    }
    owned.close().unwrap();
    rows
}

#[test]
fn the_writes_allowed_inside_an_ingest_closure_store_what_they_store_outside_one() {
    let inside = rows_after_writes("ingest-inside", true);
    let outside = rows_after_writes("ingest-outside", false);
    assert_eq!(inside, outside);
}

#[test]
fn the_calls_that_intern_a_name_are_refused_inside_an_ingest_closure() {
    let owned = fresh("ingest-intern");
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    w.ingest(|_| {
        for refused in [
            w.intern_label("Person").map(drop),
            w.intern_reltype("KNOWS").map(drop),
            w.intern_propkey("name").map(drop),
            w.create_index_named_for_test("Person", "name").map(drop),
            w.catalog().label_id("Person").map(drop),
            w.ingest(|_| Ok(())),
        ] {
            assert!(
                matches!(refused, Err(StorageError::BulkIngestActive)),
                "{refused:?}"
            );
        }
        Ok(())
    })
    .unwrap();
    w.commit().unwrap();
    db.verify_consistency_for_test().unwrap();
    owned.close().unwrap();
}

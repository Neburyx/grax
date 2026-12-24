#![forbid(unsafe_code)]
//! Replays a small input derived from the frozen logical workload on the product storage, against
//! expectations the workload crate computes without the product.

#[path = "../../../bench/frozen-replay/mapping.rs"]
#[allow(dead_code, reason = "shared with another build that uses other parts")]
mod mapping;
#[path = "../../../bench/frozen-replay/projection.rs"]
#[allow(dead_code, reason = "shared with another build that uses other parts")]
mod projection;

use grax_storage::Database;
use grax_testkit::TemporaryDatabaseTarget;
use mapping::{Commit, NODES_PER_COMMIT};
use projection::{BASE_EDGES, EDGES, PAYLOADS, REMAPPED_GRAPH_SHA256, REMAPPED_NODES};
use rocksdb_spike_workload::{
    encode_edge_record, materialize_edge_record, verify_codecs, EdgeStream, Manifest, Regime,
    StoredValue,
};

#[test]
fn the_codecs_the_input_and_the_expected_graph_are_pinned() {
    // The workload crate is built here with this workspace's serializer, not with its own.
    verify_codecs().unwrap();

    let edges = projection::prefix_edges(REMAPPED_NODES).unwrap();
    assert_eq!(edges.len() as u64, EDGES);
    assert!(edges.iter().map(|edge| edge.edge_id).eq(0..EDGES));
    assert!(edges
        .iter()
        .all(|edge| edge.src < REMAPPED_NODES && edge.dst < REMAPPED_NODES));
    assert!(edges.iter().any(|edge| edge.src > 255));
    assert!(edges[999].self_loop);
    // The frozen one at ordinal 999 and those the fold makes.
    assert_eq!(edges.iter().filter(|edge| edge.self_loop).count(), 6);

    let manifest = Manifest::frozen();
    let stream = EdgeStream::new(&manifest, 0).unwrap();
    assert!(projection::prefix_edges(manifest.node_count().unwrap())
        .unwrap()
        .into_iter()
        .eq(stream.iter().take(EDGES as usize)));

    let bootstrap = projection::bootstrap(REMAPPED_NODES).unwrap();
    assert_eq!(bootstrap.node_count, 300);
    assert_eq!(bootstrap.next_node_id, 300);
    // 300 rows of an 8-byte key and a 2-byte record; two names of 12 and 15 bytes with 8-byte values.
    assert_eq!(bootstrap.node_table_bytes, 3_000);
    assert_eq!(bootstrap.metadata_bytes, 43);

    for (payload, after_base, after_all) in REMAPPED_GRAPH_SHA256 {
        let state = |edges: &[_], initial| {
            projection::replay(
                REMAPPED_NODES,
                edges,
                payload,
                Regime::Server,
                32,
                0,
                initial,
            )
            .unwrap()
            .report
            .expected_graph_state
        };
        let base = state(&edges[..BASE_EDGES], None);
        assert_eq!(base.graph_sha256, after_base, "{payload:?} base");
        let all = state(&edges, None);
        assert_eq!(all.graph_sha256, after_all, "{payload:?} all");
        assert_eq!(state(&edges[BASE_EDGES..], Some(&base)), all);
    }
}

#[test]
fn a_bootstrap_larger_than_one_commit_keeps_its_ids() {
    let target = TemporaryDatabaseTarget::reserve("frozen-bootstrap").unwrap();
    let db = Database::create(target.path()).unwrap();
    let nodes = NODES_PER_COMMIT + 1;
    assert_eq!(mapping::bootstrap_nodes(&db, nodes).unwrap(), 2);
    assert_eq!(db.node_count().unwrap(), nodes);
    db.close().unwrap();
}

#[test]
fn a_value_the_payloads_never_hold_is_refused() {
    assert!(mapping::product_value(StoredValue::Null).is_err());
}

#[test]
fn both_write_paths_commit_the_expected_groups_and_records() {
    let edges = projection::prefix_edges(REMAPPED_NODES).unwrap();
    let cells = [
        (Regime::Server, 32, [vec![32; 31], vec![9]].concat()),
        (Regime::Ingest, 1_000, vec![1_000, 1]),
    ];
    for payload in PAYLOADS {
        for (regime, setting, sizes) in &cells {
            let cell = format!("{payload:?} {regime:?}");
            let target = TemporaryDatabaseTarget::reserve("frozen-replay").unwrap();
            let db = Database::create(target.path()).unwrap();
            let initial = mapping::bootstrap_nodes(&db, REMAPPED_NODES).unwrap();
            assert_eq!(initial, 1, "one bootstrap commit");
            assert_eq!(db.node_count().unwrap(), REMAPPED_NODES);

            let replay = projection::replay(
                REMAPPED_NODES,
                &edges,
                payload,
                *regime,
                *setting,
                initial,
                None,
            )
            .unwrap();
            let commits = mapping::write_transactions(&db, &replay.transactions, payload).unwrap();

            let expected: Vec<Commit> = (initial + 1..)
                .zip(sizes)
                .map(|(sequence, &edges)| Commit { edges, sequence })
                .collect();
            assert_eq!(commits, expected, "{cell}");
            let report = replay.report.physical_commits;
            assert_eq!(
                commits.len() as u64,
                report.observed_physical_commit_count,
                "{cell}"
            );
            assert_eq!(
                db.commit_seq().unwrap(),
                report.final_commit_sequence,
                "{cell}"
            );

            let rows = db.store_rows_for_test().unwrap();
            let (_, records) = rows.iter().find(|(family, _)| *family == "edges").unwrap();
            let frozen: Vec<(Vec<u8>, Vec<u8>)> = edges
                .iter()
                .map(|&edge| {
                    let record = materialize_edge_record(edge, payload);
                    (
                        edge.edge_id.to_be_bytes().to_vec(),
                        encode_edge_record(&record).unwrap(),
                    )
                })
                .collect();
            assert_eq!(records, &frozen, "{cell}");
            db.close().unwrap();
        }
    }
}

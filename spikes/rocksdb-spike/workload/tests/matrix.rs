use rocksdb_spike_workload::{
    full_matrix_oracle, full_matrix_oracle_digest, matrix_cells, operation_replay_digest,
    qualify_operation_replay, verify_full_matrix_oracle, LogicalOperation, Manifest, PayloadKind,
    Regime, FROZEN_FULL_MATRIX_ORACLE_SHA256, QUALIFICATION_REPLAY_EDGES,
};
use std::collections::{BTreeMap, BTreeSet};

#[test]
fn frozen_matrix_has_exactly_one_of_every_required_coordinate() {
    let manifest = Manifest::frozen();
    let cells = matrix_cells(&manifest).unwrap();
    assert_eq!(cells.len(), 128);
    assert_eq!(cells.iter().collect::<BTreeSet<_>>().len(), 128);

    let mut by_regime = BTreeMap::new();
    for cell in &cells {
        *by_regime.entry(cell.regime).or_insert(0usize) += 1;
        assert_eq!(cell.total_edges, 5_000_000 + cell.growth_edges);
    }
    assert_eq!(by_regime[&Regime::Server], 48);
    assert_eq!(by_regime[&Regime::Ingest], 80);
    assert_eq!(
        cells
            .iter()
            .map(|cell| cell.payload)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            PayloadKind::ImdbThreeProperty,
            PayloadKind::GraxbenchOneProperty,
        ])
    );
    assert_eq!(
        cells.iter().map(|cell| cell.sync).collect::<BTreeSet<_>>(),
        BTreeSet::from([false, true])
    );
    assert_eq!(
        cells
            .iter()
            .map(|cell| cell.growth_edges)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([0, 1_000_000, 5_000_000, 10_000_000])
    );
    for payload in [
        PayloadKind::ImdbThreeProperty,
        PayloadKind::GraxbenchOneProperty,
    ] {
        for sync in [true, false] {
            for growth in [0, 1_000_000, 5_000_000, 10_000_000] {
                for (regime, settings) in [
                    (Regime::Server, &[1, 8, 32][..]),
                    (Regime::Ingest, &[1, 10, 100, 1_000, 10_000][..]),
                ] {
                    for setting in settings {
                        assert_eq!(
                            cells
                                .iter()
                                .filter(|cell| {
                                    cell.payload == payload
                                        && cell.sync == sync
                                        && cell.growth_edges == growth
                                        && cell.regime == regime
                                        && cell.grouping_setting == *setting
                                })
                                .count(),
                            1
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn public_stream_is_bounded_and_shared_by_sync_arms_and_mock_adapters() {
    let manifest = Manifest::frozen();
    let cells = matrix_cells(&manifest).unwrap();
    let sync = cells
        .iter()
        .find(|cell| {
            cell.payload == PayloadKind::ImdbThreeProperty
                && cell.sync
                && cell.growth_edges == 10_000_000
                && cell.regime == Regime::Ingest
                && cell.grouping_setting == 10
        })
        .unwrap();
    let no_sync = cells
        .iter()
        .find(|cell| {
            cell.payload == sync.payload
                && !cell.sync
                && cell.growth_edges == sync.growth_edges
                && cell.regime == sync.regime
                && cell.grouping_setting == sync.grouping_setting
        })
        .unwrap();
    assert_eq!(
        sync.transaction_stream(&manifest).unwrap().size_hint(),
        (1_500_000, Some(1_500_000))
    );
    let left = sync
        .transaction_stream_range(&manifest, 0, 21)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let right = no_sync
        .transaction_stream_range(&manifest, 0, 21)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(left, right);

    // A downstream adapter needs only public transactions and their typed operations.
    let mut reads = 0u64;
    let mut mutations = 0u64;
    for transaction in left {
        transaction.validate().unwrap();
        for operation in transaction.operations {
            match operation {
                LogicalOperation::EndpointRead(_) => reads += 1,
                LogicalOperation::Mutation(_) => mutations += 1,
            }
        }
    }
    assert_eq!(reads, 42);
    assert!(mutations > 6 * 21);
}

#[test]
fn bounded_operation_replay_covers_all_cells_and_pins_its_digest() {
    let qualification = qualify_operation_replay(&Manifest::frozen()).unwrap();
    assert_eq!(qualification.declared_cell_count, 128);
    assert_eq!(qualification.cells.len(), 128);
    assert_eq!(qualification.replay_edge_limit, QUALIFICATION_REPLAY_EDGES);
    assert_eq!(
        qualification.operation_replay_sha256,
        "90e03f9c08866be0f017ada9cebdee5026af6364b20e4e34a16bd407fffe24d2"
    );
    assert_eq!(
        operation_replay_digest(&qualification).unwrap(),
        qualification.operation_replay_sha256
    );

    let mut graph_ids: BTreeMap<PayloadKind, BTreeSet<String>> = BTreeMap::new();
    let mut physical_ids = BTreeSet::new();
    for qualified in &qualification.cells {
        assert_eq!(qualified.replayed_prefix_edges, 1_001);
        assert_eq!(qualified.report.denominators.input_edge_count, 1_001);
        assert_eq!(qualified.report.denominators.committed_edge_count, 1_001);
        assert_eq!(qualified.report.denominators.self_loop_count, 1);
        assert!(qualified.coordinate.total_edges >= 5_000_000);
        assert_eq!(
            qualified.report.expected_graph_state,
            qualified.report.observed_graph_state
        );
        graph_ids
            .entry(qualified.coordinate.payload)
            .or_default()
            .insert(qualified.report.expected_graph_state.graph_sha256.clone());
        physical_ids.insert((
            qualified.report.physical_commits.sync,
            qualified
                .report
                .physical_commits
                .observed_physical_commit_count,
            qualified.report.physical_commits.grouping_sha256.clone(),
        ));
    }
    assert!(graph_ids.values().all(|identities| identities.len() == 1));
    assert_ne!(
        graph_ids[&PayloadKind::ImdbThreeProperty],
        graph_ids[&PayloadKind::GraxbenchOneProperty]
    );
    assert_eq!(physical_ids.len(), 14);
}

#[test]
fn full_matrix_oracle_reports_every_complete_checkpoint_cell() {
    let oracle = full_matrix_oracle(&Manifest::frozen()).unwrap();
    assert_eq!(oracle.cells.len(), 128);
    assert_eq!(oracle.full_oracle_sha256, FROZEN_FULL_MATRIX_ORACLE_SHA256);
    assert_eq!(
        full_matrix_oracle_digest(&oracle).unwrap(),
        oracle.full_oracle_sha256
    );
    verify_full_matrix_oracle(&oracle).unwrap();

    let mut totals_by_payload: BTreeMap<PayloadKind, BTreeSet<(u64, String)>> = BTreeMap::new();
    for cell in &oracle.cells {
        assert_eq!(
            cell.denominators.input_edge_count,
            cell.coordinate.total_edges
        );
        assert_eq!(
            cell.denominators.committed_edge_count,
            cell.coordinate.total_edges
        );
        assert_eq!(
            cell.denominators.endpoint_read_count,
            2 * cell.coordinate.total_edges
        );
        assert_eq!(
            cell.expected_graph_state.edge_count,
            cell.coordinate.total_edges
        );
        assert_eq!(
            cell.expected_graph_state.next_edge_id,
            cell.coordinate.total_edges
        );
        totals_by_payload
            .entry(cell.coordinate.payload)
            .or_default()
            .insert((
                cell.coordinate.total_edges,
                cell.expected_graph_state.graph_sha256.clone(),
            ));
        let n = cell.coordinate.total_edges;
        let l = n / 1_000;
        let commits = n.div_ceil(cell.coordinate.grouping_setting);
        let expected = match cell.coordinate.regime {
            Regime::Server => 9 * n + l + commits,
            Regime::Ingest => {
                6 * n
                    + cell.denominators.batch_local_distinct_degree_keys_d
                    + cell.denominators.batch_local_distinct_reltypes_r
                    + l
                    + commits
            }
        };
        assert_eq!(cell.denominators.key_mutation_count, expected);
    }
    assert!(totals_by_payload.values().all(|states| states.len() == 4));

    let mut corrupt = oracle.clone();
    corrupt.cells[0].denominators.committed_edge_count -= 1;
    assert!(verify_full_matrix_oracle(&corrupt).is_err());
}

#[test]
fn manifest_coordinate_and_range_drift_fail_closed() {
    let manifest = Manifest::frozen();
    let mut drifted_manifest = manifest.clone();
    drifted_manifest.ingest_batch_sizes.push(99);
    assert!(matrix_cells(&drifted_manifest).is_err());

    let mut cell = matrix_cells(&manifest).unwrap().remove(0);
    cell.total_edges += 1;
    assert!(cell.transaction_stream_range(&manifest, 0, 1).is_err());

    let cell = matrix_cells(&manifest).unwrap().remove(0);
    assert!(cell
        .transaction_stream_range(&manifest, cell.total_edges - 1, 2)
        .is_err());
    assert!(cell.cell_spec(0).is_err());
    assert!(cell.cell_spec(cell.total_edges + 1).is_err());
}

use rocksdb_spike_workload::{
    group_transactions, replay_cell, server_transaction, verify_graph_state, ActiveTable, CellSpec,
    EdgeInput, EdgeStream, LogicalOperation, Manifest, MutationKind, PayloadKind, Regime,
};

fn fixture(count: usize) -> (Manifest, EdgeStream, Vec<EdgeInput>) {
    let manifest = Manifest::frozen();
    let stream = EdgeStream::new(&manifest, 0).unwrap();
    let edges = stream.iter().take(count).collect();
    (manifest, stream, edges)
}

fn report(
    regime: Regime,
    setting: u64,
    payload: PayloadKind,
    sync: bool,
    count: usize,
) -> rocksdb_spike_workload::ReplayReport {
    let (manifest, stream, edges) = fixture(count);
    let transactions = group_transactions(&manifest, regime, setting, &edges).unwrap();
    replay_cell(
        CellSpec {
            payload,
            sync,
            regime,
            grouping_setting: setting,
            input_edge_start: 0,
            input_edge_count: count as u64,
            initial_commit_sequence: 0,
            expected_physical_commit_count: Some((count as u64).div_ceil(setting)),
        },
        stream.node_count(),
        manifest.reltype_cardinality,
        None,
        &transactions,
    )
    .unwrap()
}

#[test]
fn server_and_ingest_replay_to_the_same_graph_state() {
    let server = report(
        Regime::Server,
        32,
        PayloadKind::ImdbThreeProperty,
        true,
        1_001,
    );
    let ingest = report(
        Regime::Ingest,
        100,
        PayloadKind::ImdbThreeProperty,
        true,
        1_001,
    );
    assert_eq!(server.expected_graph_state, server.observed_graph_state);
    assert_eq!(server.expected_graph_state, ingest.expected_graph_state);
    assert_ne!(server.physical_commits, ingest.physical_commits);
}

#[test]
fn grouping_and_sync_change_only_physical_identity() {
    let one = report(
        Regime::Server,
        1,
        PayloadKind::GraxbenchOneProperty,
        true,
        35,
    );
    let eight = report(
        Regime::Server,
        8,
        PayloadKind::GraxbenchOneProperty,
        false,
        35,
    );
    assert_eq!(one.expected_graph_state, eight.expected_graph_state);
    assert_eq!(one.physical_commits.final_commit_sequence, 35);
    assert_eq!(eight.physical_commits.final_commit_sequence, 5);
    assert_eq!(eight.physical_commits.partial_tail_edges, 3);
    assert_ne!(one.physical_commits, eight.physical_commits);
}

#[test]
fn server_cap_accepts_observed_sub_cap_groups_without_inventing_a_commit_count() {
    let (manifest, stream, edges) = fixture(5);
    let transactions = vec![
        server_transaction(&edges[..3]).unwrap(),
        server_transaction(&edges[3..]).unwrap(),
    ];
    let observed = replay_cell(
        CellSpec {
            payload: PayloadKind::GraxbenchOneProperty,
            sync: true,
            regime: Regime::Server,
            grouping_setting: 8,
            input_edge_start: 0,
            input_edge_count: 5,
            initial_commit_sequence: 0,
            expected_physical_commit_count: None,
        },
        stream.node_count(),
        manifest.reltype_cardinality,
        None,
        &transactions,
    )
    .unwrap();
    assert_eq!(
        observed.physical_commits.expected_physical_commit_count,
        None
    );
    assert_eq!(observed.physical_commits.observed_physical_commit_count, 2);
    assert_eq!(observed.physical_commits.largest_group, 3);
    assert_eq!(observed.physical_commits.final_commit_sequence, 2);
}

#[test]
fn nonzero_edge_range_continues_prior_graph_and_metadata_state() {
    let baseline = report(Regime::Server, 8, PayloadKind::ImdbThreeProperty, true, 10);
    let (manifest, stream, _) = fixture(1);
    let growth = stream.iter().skip(10).take(5).collect::<Vec<_>>();
    let transactions = group_transactions(&manifest, Regime::Server, 8, &growth).unwrap();
    let continued = replay_cell(
        CellSpec {
            payload: PayloadKind::ImdbThreeProperty,
            sync: false,
            regime: Regime::Server,
            grouping_setting: 8,
            input_edge_start: 10,
            input_edge_count: 5,
            initial_commit_sequence: baseline.physical_commits.final_commit_sequence,
            expected_physical_commit_count: Some(1),
        },
        stream.node_count(),
        manifest.reltype_cardinality,
        Some(&baseline.expected_graph_state),
        &transactions,
    )
    .unwrap();
    assert_eq!(continued.expected_graph_state.edge_count, 15);
    assert_eq!(continued.expected_graph_state.next_edge_id, 15);
    assert_eq!(
        continued.expected_graph_state.edge_records.contributions,
        15
    );
    assert_eq!(continued.physical_commits.final_commit_sequence, 3);
}

#[test]
fn payloads_are_separate_but_structural_indexes_are_identical() {
    let imdb = report(Regime::Server, 8, PayloadKind::ImdbThreeProperty, true, 40);
    let synthetic = report(
        Regime::Server,
        8,
        PayloadKind::GraxbenchOneProperty,
        true,
        40,
    );
    assert_ne!(
        imdb.expected_graph_state.edge_records,
        synthetic.expected_graph_state.edge_records
    );
    assert_eq!(
        imdb.expected_graph_state.outgoing_adjacency,
        synthetic.expected_graph_state.outgoing_adjacency
    );
    assert_eq!(
        imdb.expected_graph_state.endpoint_pairs,
        synthetic.expected_graph_state.endpoint_pairs
    );
    assert_ne!(
        imdb.denominators.payload_bytes,
        synthetic.denominators.payload_bytes
    );
}

#[test]
fn denominators_name_exact_server_and_ingest_formulas() {
    let server = report(
        Regime::Server,
        8,
        PayloadKind::ImdbThreeProperty,
        true,
        1_001,
    );
    let sd = &server.denominators;
    assert_eq!(sd.input_edge_count, 1_001);
    assert_eq!(sd.committed_edge_count, 1_001);
    assert_eq!(sd.self_loop_count, 1);
    assert_eq!(sd.endpoint_read_count, 2_002);
    assert_eq!(sd.expected_physical_commit_count, Some(126));
    assert_eq!(sd.key_mutation_count, 9 * 1_001 + 1 + 126);
    assert_eq!(sd.mutations_by_kind[&MutationKind::BlindPut], 4 * 1_001);
    assert_eq!(
        sd.mutations_by_kind[&MutationKind::ReadModifyWrite],
        sd.key_mutation_count - 4 * 1_001
    );
    assert_eq!(sd.mutations_by_table[&ActiveTable::SelfLoopDegree], 1);
    assert_eq!(
        sd.mutations_by_kind_and_table[&ActiveTable::OutPair][&MutationKind::BlindPut],
        1_001
    );
    assert_eq!(
        sd.mutations_by_kind_and_table[&ActiveTable::Degree][&MutationKind::ReadModifyWrite],
        2_002
    );
    assert!(sd.canonical_encoded_mutation_bytes > sd.payload_bytes);

    let ingest = report(
        Regime::Ingest,
        100,
        PayloadKind::ImdbThreeProperty,
        false,
        1_001,
    );
    let id = &ingest.denominators;
    assert_eq!(id.expected_physical_commit_count, Some(11));
    assert_eq!(
        id.key_mutation_count,
        6 * 1_001
            + id.batch_local_distinct_degree_keys_d
            + id.batch_local_distinct_reltypes_r
            + 1
            + 11
    );
}

#[test]
fn index_visible_state_names_active_projections_and_inactive_tables() {
    let state = report(
        Regime::Server,
        32,
        PayloadKind::GraxbenchOneProperty,
        true,
        32,
    )
    .expected_graph_state;
    assert_eq!(state.index_visible.edge_records, state.edge_records);
    assert_eq!(
        state.index_visible.outgoing_adjacency,
        state.outgoing_adjacency
    );
    assert_eq!(state.index_visible.unchanged_tables.len(), 15);
    assert!(state
        .index_visible
        .unchanged_tables
        .contains(&"prop_index".to_string()));
    assert_eq!(state.node_count, 1_628_665);
    assert_eq!(state.next_node_id, 1_628_665);
    assert_eq!(state.node_records.contributions, 1_628_665);
}

#[test]
fn operation_corruption_and_out_of_domain_endpoints_fail() {
    let (manifest, stream, edges) = fixture(2);
    let mut transactions = group_transactions(&manifest, Regime::Server, 1, &edges).unwrap();
    transactions[0].operations.swap(0, 1);
    let error = replay_cell(
        CellSpec {
            payload: PayloadKind::GraxbenchOneProperty,
            sync: true,
            regime: Regime::Server,
            grouping_setting: 1,
            input_edge_start: 0,
            input_edge_count: 2,
            initial_commit_sequence: 0,
            expected_physical_commit_count: Some(2),
        },
        stream.node_count(),
        8,
        None,
        &transactions,
    )
    .unwrap_err();
    assert!(error.contains("logical operation drift"));

    let invalid = EdgeInput {
        edge_id: 0,
        src: stream.node_count(),
        dst: 0,
        reltype: 0,
        property_seed: 1,
        self_loop: false,
    };
    let transaction = server_transaction(&[invalid]).unwrap();
    let error = replay_cell(
        CellSpec {
            payload: PayloadKind::GraxbenchOneProperty,
            sync: true,
            regime: Regime::Server,
            grouping_setting: 1,
            input_edge_start: 0,
            input_edge_count: 1,
            initial_commit_sequence: 0,
            expected_physical_commit_count: Some(1),
        },
        stream.node_count(),
        8,
        None,
        &[transaction],
    )
    .unwrap_err();
    assert!(error.contains("outside fixed node domain"));
}

#[test]
fn duplicate_retyped_and_state_corruption_fail_closed() {
    let (manifest, stream, edges) = fixture(2);
    let first = server_transaction(&edges[..1]).unwrap();
    let error = replay_cell(
        CellSpec {
            payload: PayloadKind::ImdbThreeProperty,
            sync: true,
            regime: Regime::Server,
            grouping_setting: 1,
            input_edge_start: 0,
            input_edge_count: 2,
            initial_commit_sequence: 0,
            expected_physical_commit_count: Some(2),
        },
        stream.node_count(),
        8,
        None,
        &[first.clone(), first],
    )
    .unwrap_err();
    assert!(error.contains("allocation"));

    let mut retyped = group_transactions(&manifest, Regime::Server, 1, &edges[..1]).unwrap();
    let mutation = retyped[0]
        .operations
        .iter_mut()
        .find_map(|operation| match operation {
            LogicalOperation::Mutation(mutation) => Some(mutation),
            _ => None,
        })
        .unwrap();
    mutation.kind = MutationKind::BlindPut;
    assert!(replay_cell(
        CellSpec {
            payload: PayloadKind::ImdbThreeProperty,
            sync: true,
            regime: Regime::Server,
            grouping_setting: 1,
            input_edge_start: 0,
            input_edge_count: 1,
            initial_commit_sequence: 0,
            expected_physical_commit_count: Some(1),
        },
        stream.node_count(),
        8,
        None,
        &retyped,
    )
    .is_err());

    let report = report(Regime::Server, 1, PayloadKind::ImdbThreeProperty, true, 1);
    let mut corrupt = report.observed_graph_state.clone();
    corrupt.edge_count += 1;
    assert!(verify_graph_state(&report.expected_graph_state, &corrupt).is_err());
}

#[test]
fn impossible_declared_counts_fail_loudly_without_arithmetic_overflow() {
    let error = replay_cell(
        CellSpec {
            payload: PayloadKind::GraxbenchOneProperty,
            sync: false,
            regime: Regime::Server,
            grouping_setting: 2,
            input_edge_start: 0,
            input_edge_count: u64::MAX,
            initial_commit_sequence: 0,
            expected_physical_commit_count: Some(1),
        },
        1,
        8,
        None,
        &[],
    )
    .unwrap_err();
    assert!(error.contains("physical grouping drifted"));
}

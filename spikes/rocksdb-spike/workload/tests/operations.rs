use rocksdb_spike_workload::{
    group_transactions, ingest_transaction, server_transaction, ActiveTable, EdgeInput, LogicalKey,
    LogicalOperation, LogicalValue, Manifest, MetaKey, MutationKind, Regime,
};
use sha2::{Digest, Sha256};

fn edge(edge_id: u64, src: u64, dst: u64, reltype: u32) -> EdgeInput {
    EdgeInput {
        edge_id,
        src,
        dst,
        reltype,
        property_seed: edge_id.wrapping_mul(17),
        self_loop: src == dst,
    }
}

#[test]
fn one_server_edge_has_the_exact_ten_mutation_seven_table_shape() {
    let transaction = server_transaction(&[edge(7, 1, 2, 3)]).unwrap();
    let summary = transaction.validate().unwrap();
    assert_eq!(summary.edge_count, 1);
    assert_eq!(summary.endpoint_read_count, 2);
    assert_eq!(summary.mutation_count, 10);
    assert_eq!(summary.blind_put_count, 4);
    assert_eq!(summary.read_modify_write_count, 6);
    assert_eq!(summary.mutations_by_table.len(), 7);
    assert_eq!(summary.mutations_by_table[&ActiveTable::Meta], 3);
    assert_eq!(summary.mutations_by_table[&ActiveTable::Degree], 2);
    assert_eq!(
        transaction.operations.last(),
        Some(&LogicalOperation::Mutation(
            rocksdb_spike_workload::LogicalMutation {
                table: ActiveTable::Meta,
                kind: MutationKind::ReadModifyWrite,
                key: LogicalKey::Meta {
                    key: MetaKey::CommitSeq
                },
                value: LogicalValue::CounterDelta { delta: 1 },
            }
        ))
    );
}

#[test]
fn self_loop_adds_one_rmw_in_the_eighth_table() {
    let summary = server_transaction(&[edge(8, 4, 4, 2)])
        .unwrap()
        .validate()
        .unwrap();
    assert_eq!(summary.endpoint_read_count, 2);
    assert_eq!(summary.self_loop_count, 1);
    assert_eq!(summary.mutation_count, 11);
    assert_eq!(summary.read_modify_write_count, 7);
    assert_eq!(summary.mutations_by_table.len(), 8);
    assert_eq!(summary.mutations_by_table[&ActiveTable::SelfLoopDegree], 1);
}

#[test]
fn server_and_ingest_use_their_distinct_exact_formulas() {
    let edges = [edge(10, 1, 2, 0), edge(11, 1, 2, 0), edge(12, 1, 1, 1)];
    let server = server_transaction(&edges).unwrap().validate().unwrap();
    assert_eq!(server.endpoint_read_count, 6);
    assert_eq!(server.self_loop_count, 1);
    assert_eq!(server.mutation_count, 29); // 9N + L + 1

    let ingest = ingest_transaction(&edges).unwrap().validate().unwrap();
    assert_eq!(ingest.endpoint_read_count, 6);
    assert_eq!(ingest.distinct_degree_keys, 4);
    assert_eq!(ingest.distinct_reltypes, 2);
    assert_eq!(ingest.mutation_count, 26); // 6N + D + R + L + 1
    assert_eq!(ingest.blind_put_count, 12);
    assert_eq!(ingest.read_modify_write_count, 14);
    assert_ne!(server.mutation_count, ingest.mutation_count);
}

#[test]
fn complete_server_and_ingest_operation_streams_match_goldens() {
    let server = server_transaction(&[edge(7, 1, 2, 3)]).unwrap();
    assert_eq!(
        operation_digest(&server.operations),
        "a68eb30a1cc2580d1f4781387f5896d99a4c5c33515d61a24f0c899c42f23c05"
    );

    let edges = [edge(10, 1, 2, 0), edge(11, 1, 2, 0), edge(12, 1, 1, 1)];
    let ingest = ingest_transaction(&edges).unwrap();
    assert_eq!(
        operation_digest(&ingest.operations),
        "9cd838fd6833465999e5948006dfda647ac7c7ce8b77e6d558e4091f42179941"
    );

    let deltas: Vec<_> = ingest
        .operations
        .iter()
        .filter_map(|operation| match operation {
            LogicalOperation::Mutation(mutation) => match (&mutation.key, &mutation.value) {
                (
                    LogicalKey::Degree { .. } | LogicalKey::Reltype { .. },
                    LogicalValue::CounterDelta { delta },
                ) => Some(*delta),
                _ => None,
            },
            LogicalOperation::EndpointRead(_) => None,
        })
        .collect();
    assert_eq!(deltas, [2, 1, 1, 2, 2, 1]);
}

#[test]
fn approved_grouping_preserves_partial_tails_and_one_commit_seq_per_group() {
    let manifest = Manifest::frozen();
    let edges: Vec<_> = (0..35)
        .map(|id| edge(id, id % 5, (id + 1) % 5, 0))
        .collect();
    let server = group_transactions(&manifest, Regime::Server, 32, &edges).unwrap();
    assert_eq!(server.len(), 2);
    assert_eq!(server[0].edges.len(), 32);
    assert_eq!(server[1].edges.len(), 3);
    for transaction in &server {
        let commit_seq_count = transaction
            .operations
            .iter()
            .filter(|operation| {
                matches!(
                    operation,
                    LogicalOperation::Mutation(mutation)
                        if mutation.key == LogicalKey::Meta { key: MetaKey::CommitSeq }
                )
            })
            .count();
        assert_eq!(commit_seq_count, 1);
    }

    let ingest = group_transactions(&manifest, Regime::Ingest, 10, &edges).unwrap();
    assert_eq!(
        ingest.iter().map(|txn| txn.edges.len()).collect::<Vec<_>>(),
        [10, 10, 10, 5]
    );
    assert!(group_transactions(&manifest, Regime::Server, 10, &edges).is_err());
    assert!(group_transactions(&manifest, Regime::Ingest, 32, &edges).is_err());
    assert!(group_transactions(&manifest, Regime::Server, 1, &[])
        .unwrap()
        .is_empty());
}

#[test]
fn empty_transactions_marker_drift_and_operation_drift_fail() {
    assert!(server_transaction(&[]).is_err());
    assert!(ingest_transaction(&[]).is_err());

    let mut wrongly_marked = edge(1, 1, 2, 0);
    wrongly_marked.self_loop = true;
    assert!(server_transaction(&[wrongly_marked]).is_err());

    let mut drifted = ingest_transaction(&[edge(1, 1, 2, 0)]).unwrap();
    drifted.operations.pop();
    assert!(drifted.validate().is_err());

    let valid = server_transaction(&[edge(1, 1, 2, 0)]).unwrap();
    let mut reordered = valid.clone();
    reordered.operations.swap(0, 1);
    assert!(reordered.validate().is_err());

    let mutation_index = valid
        .operations
        .iter()
        .position(|operation| matches!(operation, LogicalOperation::Mutation(_)))
        .unwrap();
    let mut wrong_kind = valid.clone();
    let LogicalOperation::Mutation(mutation) = &mut wrong_kind.operations[mutation_index] else {
        unreachable!()
    };
    mutation.kind = MutationKind::BlindPut;
    assert!(wrong_kind.validate().is_err());

    let mut wrong_table = valid.clone();
    let LogicalOperation::Mutation(mutation) = &mut wrong_table.operations[mutation_index] else {
        unreachable!()
    };
    mutation.table = ActiveTable::Edges;
    assert!(wrong_table.validate().is_err());

    let mut wrong_key = valid.clone();
    let LogicalOperation::Mutation(mutation) = &mut wrong_key.operations[mutation_index] else {
        unreachable!()
    };
    mutation.key = LogicalKey::Meta {
        key: MetaKey::CommitSeq,
    };
    assert!(wrong_key.validate().is_err());

    let mut wrong_value = valid;
    let LogicalOperation::Mutation(mutation) = &mut wrong_value.operations[mutation_index] else {
        unreachable!()
    };
    mutation.value = LogicalValue::CounterDelta { delta: 99 };
    assert!(wrong_value.validate().is_err());
}

#[test]
fn public_transactions_cannot_forge_self_loop_identity_coherently() {
    let mut false_loop = server_transaction(&[edge(1, 1, 2, 0)]).unwrap();
    false_loop.edges[0].self_loop = true;
    false_loop.operations.insert(
        false_loop.operations.len() - 1,
        LogicalOperation::Mutation(rocksdb_spike_workload::LogicalMutation {
            table: ActiveTable::SelfLoopDegree,
            kind: MutationKind::ReadModifyWrite,
            key: LogicalKey::SelfLoop {
                node: 1,
                reltype: 0,
            },
            value: LogicalValue::CounterDelta { delta: 1 },
        }),
    );
    assert!(false_loop.validate().is_err());

    let mut hidden_loop = server_transaction(&[edge(2, 3, 3, 0)]).unwrap();
    hidden_loop.edges[0].self_loop = false;
    hidden_loop
        .operations
        .remove(hidden_loop.operations.len() - 2);
    assert!(hidden_loop.validate().is_err());
}

fn operation_digest(operations: &[LogicalOperation]) -> String {
    let bytes = serde_json::to_vec(operations).unwrap();
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

use rocksdb_spike_workload::{
    canonical_key, encode_edge_record, k_degree, k_node_ty, k_out, k_pair, materialize_edge_record,
    mutation_bytes, server_transaction, verify_codecs, ActiveTable, CanonicalKey, EdgeInput,
    LogicalKey, LogicalMutation, LogicalOperation, LogicalValue, MutationKind, PayloadKind,
    PropKeyId, StoredValue,
};
use std::collections::BTreeMap;

fn edge() -> EdgeInput {
    EdgeInput {
        edge_id: 0x0d0e_0f10_1112_1314,
        src: 0x0102_0304_0506_0708,
        dst: 0x1516_1718_191a_1b1c,
        reltype: 0x090a_0b0c,
        property_seed: 0x2122_2324_2526_2728,
        self_loop: false,
    }
}

#[test]
fn production_tuple_codecs_match_exact_big_endian_vectors() {
    assert_eq!(
        k_out(edge().src, edge().reltype, edge().edge_id),
        [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20,]
    );
    assert_eq!(
        k_pair(edge().src, edge().dst, edge().reltype, edge().edge_id),
        [
            1, 2, 3, 4, 5, 6, 7, 8, 21, 22, 23, 24, 25, 26, 27, 28, 9, 10, 11, 12, 13, 14, 15, 16,
            17, 18, 19, 20,
        ]
    );
    assert_eq!(
        k_degree(edge().src, 1, edge().reltype),
        [1, 2, 3, 4, 5, 6, 7, 8, 1, 9, 10, 11, 12]
    );
    assert_eq!(
        k_node_ty(edge().src, edge().reltype),
        [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
    );
}

#[test]
fn tuple_codecs_preserve_numeric_order_and_required_prefixes() {
    assert!(k_out(1, u32::MAX, u64::MAX) < k_out(2, 0, 0));
    assert!(k_pair(1, 9, u32::MAX, u64::MAX) < k_pair(2, 0, 0, 0));
    assert_eq!(&k_out(7, 8, 9)[..8], &7u64.to_be_bytes());
    assert_eq!(
        &k_pair(7, 8, 9, 10)[..16],
        &[7u64.to_be_bytes(), 8u64.to_be_bytes()].concat()
    );
    assert_eq!(k_degree(7, 0, 9)[8], 0);
    assert_eq!(k_degree(7, 1, 9)[8], 1);
}

#[test]
fn scalar_keys_remain_typed_and_are_never_exposed_as_adapter_bytes() {
    let transaction = server_transaction(&[edge()]).unwrap();
    let edge_key = transaction
        .operations
        .iter()
        .find_map(|operation| match operation {
            LogicalOperation::Mutation(mutation)
                if matches!(mutation.key, LogicalKey::Edge { .. }) =>
            {
                Some(mutation)
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(
        canonical_key(edge_key).unwrap(),
        CanonicalKey::TypedU64(edge().edge_id)
    );

    let reltype_key = transaction
        .operations
        .iter()
        .find_map(|operation| match operation {
            LogicalOperation::Mutation(mutation)
                if matches!(mutation.key, LogicalKey::Reltype { .. }) =>
            {
                Some(mutation)
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(
        canonical_key(reltype_key).unwrap(),
        CanonicalKey::TypedU32(edge().reltype)
    );
}

#[test]
fn postcard_records_pin_both_separate_payload_shapes() {
    verify_codecs().unwrap();
    let imdb = materialize_edge_record(edge(), PayloadKind::ImdbThreeProperty);
    let graxbench = materialize_edge_record(edge(), PayloadKind::GraxbenchOneProperty);
    assert_eq!(imdb.props.len(), 3);
    assert_eq!(graxbench.props.len(), 1);
    assert!(matches!(imdb.props[&PropKeyId(0)], StoredValue::Str(_)));
    assert!(matches!(imdb.props[&PropKeyId(1)], StoredValue::Int(_)));
    assert!(matches!(imdb.props[&PropKeyId(2)], StoredValue::Str(_)));
    assert!(matches!(
        graxbench.props[&PropKeyId(0)],
        StoredValue::Int(1..=100)
    ));
    assert_ne!(
        encode_edge_record(&imdb).unwrap(),
        encode_edge_record(&graxbench).unwrap()
    );
}

#[test]
fn null_stripping_and_btree_order_are_canonical() {
    let props = BTreeMap::from([
        (PropKeyId(9), StoredValue::Int(9)),
        (PropKeyId(1), StoredValue::Null),
        (PropKeyId(3), StoredValue::Int(3)),
    ]);
    let stripped = rocksdb_spike_workload::record::strip_nulls(props);
    assert_eq!(
        stripped.keys().copied().collect::<Vec<_>>(),
        [PropKeyId(3), PropKeyId(9)]
    );
}

#[test]
fn canonical_mutation_accounting_covers_every_active_shape() {
    let transaction = server_transaction(&[edge()]).unwrap();
    let mut observed = BTreeMap::new();
    for operation in &transaction.operations {
        if let LogicalOperation::Mutation(mutation) = operation {
            let sizes = mutation_bytes(mutation, PayloadKind::GraxbenchOneProperty).unwrap();
            assert_eq!(
                sizes.canonical_mutation_bytes,
                sizes.key_bytes + sizes.value_bytes
            );
            observed.insert(mutation.table, sizes);
        }
    }
    assert_eq!(
        observed[&rocksdb_spike_workload::ActiveTable::OutAdj].canonical_mutation_bytes,
        28
    );
    assert_eq!(
        observed[&rocksdb_spike_workload::ActiveTable::InAdj].canonical_mutation_bytes,
        28
    );
    assert_eq!(
        observed[&rocksdb_spike_workload::ActiveTable::OutPair].canonical_mutation_bytes,
        28
    );
    assert_eq!(
        observed[&rocksdb_spike_workload::ActiveTable::Degree].canonical_mutation_bytes,
        21
    );
    assert_eq!(
        observed[&rocksdb_spike_workload::ActiveTable::StatReltypeCount].canonical_mutation_bytes,
        12
    );
    assert_eq!(
        observed[&rocksdb_spike_workload::ActiveTable::Meta].value_bytes,
        8
    );
    assert!(observed[&rocksdb_spike_workload::ActiveTable::Edges].payload_bytes > 0);

    let loop_edge = EdgeInput {
        dst: edge().src,
        self_loop: true,
        ..edge()
    };
    let loop_transaction = server_transaction(&[loop_edge]).unwrap();
    let self_loop = loop_transaction
        .operations
        .iter()
        .find_map(|operation| match operation {
            LogicalOperation::Mutation(mutation)
                if mutation.table == rocksdb_spike_workload::ActiveTable::SelfLoopDegree =>
            {
                Some(mutation)
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(
        mutation_bytes(self_loop, PayloadKind::GraxbenchOneProperty)
            .unwrap()
            .canonical_mutation_bytes,
        20
    );
}

#[test]
fn malformed_table_key_and_operand_shapes_fail_closed() {
    let wrong_key = LogicalMutation {
        table: ActiveTable::Edges,
        kind: MutationKind::BlindPut,
        key: LogicalKey::Reltype { reltype: 7 },
        value: LogicalValue::EdgeRecord { edge: edge() },
    };
    assert_eq!(
        canonical_key(&wrong_key).unwrap_err(),
        "logical key shape does not match its table"
    );

    let wrong_value = LogicalMutation {
        table: ActiveTable::OutPair,
        kind: MutationKind::BlindPut,
        key: LogicalKey::EndpointPair {
            src: 1,
            dst: 2,
            reltype: 3,
            edge: 4,
        },
        value: LogicalValue::CounterDelta { delta: 1 },
    };
    assert_eq!(
        mutation_bytes(&wrong_value, PayloadKind::ImdbThreeProperty).unwrap_err(),
        "logical mutation value does not match its table/key semantics"
    );

    let zero_delta = LogicalMutation {
        table: ActiveTable::Degree,
        kind: MutationKind::ReadModifyWrite,
        key: LogicalKey::Degree {
            node: 1,
            direction: rocksdb_spike_workload::Direction::Outgoing,
            reltype: 2,
        },
        value: LogicalValue::CounterDelta { delta: 0 },
    };
    assert!(mutation_bytes(&zero_delta, PayloadKind::GraxbenchOneProperty).is_err());
}

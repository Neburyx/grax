use rocksdb_spike_workload::{
    bootstrap_summary, encode_node_record, minimal_node_record, EndpointBootstrapStream, Manifest,
};

#[test]
fn endpoint_bootstrap_is_deterministic_complete_and_excluded_from_edge_denominators() {
    let manifest = Manifest::frozen();
    let first = bootstrap_summary(&manifest).unwrap();
    let second = bootstrap_summary(&manifest).unwrap();
    assert_eq!(first, second);
    assert_eq!(first.node_count, 1_628_665);
    assert_eq!(first.next_node_id, first.node_count);
    assert_eq!(first.next_edge_id, 0);
    assert_eq!(first.edge_count, 0);
    assert_eq!(first.initial_commit_sequence, 0);
    assert_eq!(first.encoded_node_record, vec![0, 0]);
    assert_eq!(
        first.encoded_node_record,
        encode_node_record(&minimal_node_record()).unwrap()
    );
    assert_eq!(first.node_records.contributions, first.node_count);
    assert_eq!(first.node_table_bytes, first.node_count * 10);
    assert_eq!(
        first.total_bootstrap_mutation_bytes,
        first.node_table_bytes + first.metadata_mutation_bytes
    );
    assert!(first.excluded_from_edge_run_denominators);

    let mut stream = EndpointBootstrapStream::new(&manifest).unwrap();
    assert_eq!(stream.size_hint(), (1_628_665, Some(1_628_665)));
    assert_eq!(stream.next().unwrap().node_id, 0);
    assert_eq!(stream.next().unwrap().node_id, 1);
    assert_eq!(stream.last().unwrap().node_id, 1_628_664);
}

#[test]
fn payload_value_models_and_ids_are_explicit_in_the_manifest() {
    let manifest = Manifest::frozen();
    assert_eq!(manifest.payloads[0].property_ids, [0, 1, 2]);
    assert!(manifest.payloads[0]
        .value_model
        .contains("imdb-shaped synthetic"));
    assert_eq!(manifest.payloads[1].property_ids, [0]);
    assert!(manifest.payloads[1].value_model.contains("1..=100"));
}

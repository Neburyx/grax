use rocksdb_spike_workload::{
    canonical_manifest_bytes, manifest_digest, production_schema, verify_manifest, EdgeStream,
    Manifest, FIXED_SEED_HEX,
};
use std::process::Command;

#[test]
fn frozen_manifest_contains_every_required_dimension_and_table() {
    let manifest = Manifest::frozen();
    assert_eq!(manifest.seed, FIXED_SEED_HEX);
    assert_eq!(manifest.baseline_edges, 5_000_000);
    assert_eq!(
        manifest.growth_edge_sweep,
        [0, 1_000_000, 5_000_000, 10_000_000]
    );
    assert_eq!(manifest.ingest_batch_sizes, [1, 10, 100, 1_000, 10_000]);
    assert_eq!(manifest.server_coalescing_caps, [1, 8, 32]);
    assert_eq!(manifest.payloads[0].properties.len(), 3);
    assert_eq!(manifest.payloads[1].properties.len(), 1);
    assert_eq!(manifest.schema, production_schema());
    assert_eq!(manifest.schema.len(), 24);
    assert!(manifest.schema.iter().all(|table| table.name != "default"));
    verify_manifest(&manifest).unwrap();
}

#[test]
fn canonical_materialization_and_digest_are_stable_and_sensitive() {
    let first = Manifest::frozen();
    let second = Manifest::frozen();
    assert_eq!(
        canonical_manifest_bytes(&first).unwrap(),
        canonical_manifest_bytes(&second).unwrap()
    );
    assert_eq!(
        manifest_digest(&first).unwrap(),
        manifest_digest(&second).unwrap()
    );

    let mut drifted = first.clone();
    drifted.server_coalescing_caps[2] = 31;
    assert_ne!(
        manifest_digest(&first).unwrap(),
        manifest_digest(&drifted).unwrap()
    );
    assert!(verify_manifest(&drifted).is_err());
}

#[test]
fn graph_stream_is_repeatable_heavy_tailed_and_has_exact_loop_rate() {
    let manifest = Manifest::frozen();
    let stream = EdgeStream::new(&manifest, 1_000_000).unwrap();
    assert_eq!(stream.len(), 6_000_000);
    assert_eq!(stream.baseline_range(), 0..5_000_000);
    assert_eq!(stream.growth_range(), 5_000_000..6_000_000);
    assert_eq!(stream.expected_self_loops(), 6_000);
    assert_eq!(stream.node_count(), 1_628_665);

    let first: Vec<_> = stream.iter().take(4_096).collect();
    let second: Vec<_> = EdgeStream::new(&manifest, 1_000_000)
        .unwrap()
        .iter()
        .take(4_096)
        .collect();
    assert_eq!(first, second);
    assert!(first.iter().all(|edge| edge.reltype < 8));
    assert!(first
        .iter()
        .all(|edge| edge.self_loop == (edge.src == edge.dst)));
    assert_eq!(first.iter().filter(|edge| edge.self_loop).count(), 4);

    let low_quarter = first
        .iter()
        .filter(|edge| edge.dst < stream.node_count() / 4)
        .count();
    assert!(low_quarter > first.len() / 4);
}

#[test]
fn zero_growth_is_the_unchanged_baseline_and_out_of_range_access_fails() {
    let manifest = Manifest::frozen();
    let baseline = EdgeStream::new(&manifest, 0).unwrap();
    assert!(!baseline.is_empty());
    assert_eq!(baseline.len(), 5_000_000);
    assert_eq!(baseline.baseline_range(), 0..5_000_000);
    assert_eq!(baseline.growth_range(), 5_000_000..5_000_000);
    assert_eq!(baseline.edge(0).unwrap().edge_id, 0);

    let stream = EdgeStream::new(&manifest, 1_000_000).unwrap();
    assert_eq!(baseline.edge(4_999_999), stream.edge(4_999_999));
    assert_eq!(stream.edge(5_000_000).unwrap().edge_id, 5_000_000);
    assert!(stream.edge(stream.len()).is_err());
}

#[test]
fn executable_materializes_and_verifies_the_frozen_manifest() {
    let output = Command::new(env!("CARGO_BIN_EXE_workload-materializer"))
        .arg("--verify")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("grax.phase0.workload-manifest.v1"));
    assert!(stdout.contains("\"production_table_count\":24"));
}

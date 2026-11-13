//! Tests for the benchmark harness itself.
//!
//! The comparison's whole claim rests on both engines holding one identical dataset and being asked
//! one identical question sequence. Two independent implementations produce those (Rust for the
//! loaders, Python for the networked clients), so these tests pin the contract between them: the
//! expected values below were computed by `bench/py/graxbench_spec.py` and pasted here, so a drift in
//! EITHER implementation fails this test rather than silently producing a benchmark where the two
//! engines answer different questions.
#![forbid(unsafe_code)]

use graxbench::*;

/// SplitMix64 must agree bit-for-bit with the Python implementation (which masks to 64 bits by hand
/// where Rust wraps natively — the most likely place for the two to diverge).
#[test]
fn splitmix64_matches_the_python_implementation() {
    let expected: &[(u64, u64)] = &[
        (0, 16294208416658607535),
        (1, 10451216379200822465),
        (42, 13679457532755275413),
        (9223372036854775808, 5196802822362493915),
    ];
    for &(input, want) in expected {
        assert_eq!(splitmix64(input), want, "splitmix64({input})");
    }
}

/// Every generated property and edge endpoint must match Python's prediction for the full-scale
/// spec. A mismatch here means the CSVs handed to Neo4j and the tuples written into Grax describe
/// different graphs.
#[test]
fn generated_dataset_matches_the_python_implementation() {
    let spec = Spec::FULL;
    // (key, age, country, [dst0..dst3], weight of edge 0)
    let expected: &[(u64, i64, &str, [u64; 4], i64)] = &[
        (0, 23, "ZA", [722073, 996543, 4749746, 2743628], 14),
        (1, 29, "PL", [3651366, 8801302, 9848668, 7197943], 26),
        (42, 46, "NZ", [4463117, 3622549, 8572392, 6040799], 43),
        (999999, 57, "US", [5456870, 8548812, 5578633, 3145653], 65),
        (9999999, 35, "KR", [4771262, 1190807, 5708715, 5171628], 18),
    ];
    for &(k, age, country, dsts, w0) in expected {
        assert_eq!(node_age(spec.seed, k), age, "age({k})");
        assert_eq!(node_country(spec.seed, k), country, "country({k})");
        assert_eq!(node_name(k), format!("p{k}"), "name({k})");
        for (j, &want) in dsts.iter().enumerate() {
            assert_eq!(edge_dst(&spec, k, j as u64), want, "edge_dst({k}, {j})");
        }
        assert_eq!(edge_weight(spec.seed, k, 0), w0, "weight({k}, 0)");
    }
}

/// The probe sequences must match too: if they diverge, each engine is asked about different nodes
/// and the latency comparison is meaningless even with identical data.
#[test]
fn query_key_streams_match_the_python_implementation() {
    let spec = Spec::FULL;
    assert_eq!(
        query_keys(&spec, 1, 5),
        vec![2319888, 8476133, 1474818, 6394802, 1119841]
    );
    assert_eq!(query_keys(&spec, 3, 3), vec![127966, 3396309, 2794181]);
}

/// Structural invariants the loaders rely on: an endpoint is always a valid key, and never a
/// self-loop (both loaders index a `Vec<NodeId>` with it, and a self-loop would make the degree
/// workloads incomparable between engines).
#[test]
fn every_generated_edge_endpoint_is_in_range_and_not_a_self_loop() {
    for &nodes in &[2u64, 3, 1000, 100_000] {
        let spec = Spec::scaled(nodes);
        for k in (0..nodes).step_by(((nodes / 500).max(1)) as usize) {
            for j in 0..spec.edges_per_node {
                let d = edge_dst(&spec, k, j);
                assert!(d < nodes, "dst {d} out of range for {nodes} nodes");
                assert_ne!(d, k, "self-loop at key {k}, edge {j}");
            }
        }
    }
}

/// The last edge of each node is drawn from a squared distribution to manufacture degree skew. If
/// that ever degenerated to uniform, the benchmark would quietly lose its supernode coverage, so the
/// skew is asserted: low keys must attract dramatically more of those edges than high keys.
#[test]
fn the_last_edge_of_each_node_is_skewed_toward_low_keys() {
    let spec = Spec::scaled(1_000_000);
    let last = spec.edges_per_node - 1;
    let sample = 200_000u64;
    let low = (0..sample)
        .filter(|&k| edge_dst(&spec, k, last) < 10_000)
        .count();
    let high = (0..sample)
        .filter(|&k| edge_dst(&spec, k, last) >= 990_000)
        .count();
    // Analytically P(dst < 1% of N) = sqrt(0.01) = 0.10 and P(dst >= 99% of N) = 1 - sqrt(0.99)
    // = 0.005, i.e. an expected ratio of ~20x. The threshold is set at 15x so ordinary sampling
    // noise around that expectation cannot fail the test while a loss of skew still would.
    assert!(
        low > high * 15,
        "expected a strong low-key bias, got low={low} high={high}"
    );
}

/// Nearest-rank percentiles, so a reported p50/p99 means an actual observed sample.
#[test]
fn stats_percentiles_are_nearest_rank_over_the_whole_sample() {
    use std::time::Duration;
    let samples: Vec<Duration> = (0..=100).map(Duration::from_millis).collect();
    let s = Stats::from_samples(samples, Duration::from_secs(1), 101);
    assert_eq!(s.ops, 101);
    assert!((s.p50_ms - 50.0).abs() < 1e-6, "p50 was {}", s.p50_ms);
    assert!((s.p90_ms - 90.0).abs() < 1e-6, "p90 was {}", s.p90_ms);
    assert!((s.p99_ms - 99.0).abs() < 1e-6, "p99 was {}", s.p99_ms);
    assert!((s.max_ms - 100.0).abs() < 1e-6, "max was {}", s.max_ms);
    assert!((s.ops_per_sec - 101.0).abs() < 1e-6);
}

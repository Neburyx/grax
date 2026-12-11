//! The independent root reader of the Phase 5 evidence sidecar.
//!
//! The server's bench harness (`crates/grax-server/benches/phase5_protocol/`) produces a JSON array of
//! observations; its types are `pub(crate)` inside a bench target, so this module mirrors them field
//! for field and decodes them with derived deserializers only. Every struct-shaped type denies unknown
//! fields, so an embedded threshold or any other undeclared key fails the decode instead of being
//! dropped. The mirror's structural agreement with the producer is proven by
//! `perf_gate::producer_parity`; its pinned blocks by `perf_gate::seam_guard`.
//!
//! Two deliberate differences from the producer, and only these: `EvidenceRecord::schema_version` is a
//! raw `u32` (the producer's `EvidenceSchemaVersion` newtype serializes as a bare number, and the
//! version is checked later, in coherence), and `ObservationCoordinate` denies unknown fields on its
//! container, which is where serde lets that rule govern the `ScalingPoint` struct variant.

use serde::Deserialize;

/// One frozen description of the conditions a benchmark sample was taken under, exactly the
/// producer's fifteen fields in the producer's order.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReproducibilityMetadata {
    pub seed: u64,
    pub dataset_node_count: usize,
    pub dataset_edge_count: usize,
    /// Reads the governed one-release legacy key too (Phase R Slice 8k, RD-014); removal is gated by
    /// the naming checker's `SLICE8_COMPAT_FIRST_RELEASE` trigger.
    #[serde(alias = "redb_cache_bytes")]
    pub store_cache_bytes: usize,
    pub cache_state: String,
    pub indexes: Vec<String>,
    pub service_config_fingerprint: u64,
    pub runtime_flavor: String,
    pub batch_size: usize,
    pub sample_count: usize,
    pub concurrency: usize,
    pub commit_id: String,
    pub platform: String,
    pub storage_medium: String,
    pub dedicated_host_acknowledged: bool,
}

/// Which evidence obligation a record witnesses: the two canonical protocol subjects and the six hard
/// floors HF-1..HF-6.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum EvidenceSubject {
    ProtocolOverhead,
    ReadExecutorScaling,
    Hf1IndexedPointLookup,
    Hf2OneHopExpansion,
    Hf3BatchedIngestThroughput,
    Hf4ImmediateCommitLatency,
    Hf5EngineRssCeiling,
    Hf6LargerThanCache,
}

/// A latency witness: the claimed nearest-rank p99 and the raw samples it must be recomputable from.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LatencyEvidence {
    pub p99_nanos: u64,
    pub samples_nanos: Vec<u64>,
}

/// A throughput witness: completed items over elapsed time, in a named unit.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ThroughputEvidence {
    pub items_completed: u64,
    pub elapsed_nanos: u64,
    pub unit: String,
}

/// A memory witness: engine-owned resident bytes against the configured ceiling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryEvidence {
    pub engine_owned_rss_bytes: u64,
    pub configured_ceiling_bytes: u64,
}

/// The larger-than-cache witness: workload size against cache size, correctness and termination, and
/// peak memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LargerThanCacheEvidence {
    pub dataset_bytes: u64,
    pub configured_cache_bytes: u64,
    pub expected_checksum: u64,
    pub observed_checksum: u64,
    pub termination: WorkloadTermination,
    pub peak_memory_bytes: u64,
}

/// How the larger-than-cache workload ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum WorkloadTermination {
    Completed,
    TimedOut,
    Panicked,
}

/// The measured payload of one record, externally tagged by kind.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum EvidenceKind {
    Latency(LatencyEvidence),
    Throughput(ThroughputEvidence),
    Memory(MemoryEvidence),
    LargerThanCache(LargerThanCacheEvidence),
}

/// One raw evidence record. `schema_version` is the producer's bare version number.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceRecord {
    pub schema_version: u32,
    pub subject: EvidenceSubject,
    pub kind: EvidenceKind,
}

/// Which protocol layer, scaling point or hard-floor witness produced an observation.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ObservationCoordinate {
    ProtocolLayer(String),
    ScalingPoint {
        configured_concurrency: usize,
        offered_concurrency: usize,
    },
    HardFloorWitness,
}

/// One persisted observation: the record, the conditions it was measured under and its coordinate.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub metadata: ReproducibilityMetadata,
    pub coordinate: ObservationCoordinate,
    pub evidence: EvidenceRecord,
}

/// Decode one sidecar: a JSON array of observations. Decoding validates shape only; coherence,
/// integrity and provenance are later pipeline stages.
pub fn decode_bundle(json: &str) -> Result<Vec<Observation>, serde_json::Error> {
    serde_json::from_str(json)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    /// One planted edit to a fixture bundle.
    type Plant = fn(&mut Value);

    /// The governed one-release legacy spelling of `store_cache_bytes` (Phase R Slice 8k).
    const LEGACY_CACHE_KEY: &str = "redb_cache_bytes";

    /// The producer test suite's complete metadata record, as the producer serializes it.
    fn metadata() -> Value {
        json!({
            "seed": 42,
            "dataset_node_count": 100,
            "dataset_edge_count": 200,
            "store_cache_bytes": 1024,
            "cache_state": "hot",
            "indexes": ["Label0.prop0"],
            "service_config_fingerprint": 0xDEAD_BEEF_u64,
            "runtime_flavor": "CurrentThread",
            "batch_size": 10,
            "sample_count": 5,
            "concurrency": 4,
            "commit_id": "abc123",
            "platform": "x86_64-linux, 8 logical CPUs",
            "storage_medium": "nvme-ssd",
            "dedicated_host_acknowledged": true
        })
    }

    fn expected_metadata() -> ReproducibilityMetadata {
        ReproducibilityMetadata {
            seed: 42,
            dataset_node_count: 100,
            dataset_edge_count: 200,
            store_cache_bytes: 1024,
            cache_state: "hot".to_owned(),
            indexes: vec!["Label0.prop0".to_owned()],
            service_config_fingerprint: 0xDEAD_BEEF,
            runtime_flavor: "CurrentThread".to_owned(),
            batch_size: 10,
            sample_count: 5,
            concurrency: 4,
            commit_id: "abc123".to_owned(),
            platform: "x86_64-linux, 8 logical CPUs".to_owned(),
            storage_medium: "nvme-ssd".to_owned(),
            dedicated_host_acknowledged: true,
        }
    }

    fn observation(coordinate: Value, subject: &str, kind: Value) -> Value {
        json!({
            "metadata": metadata(),
            "coordinate": coordinate,
            "evidence": {"schema_version": 1, "subject": subject, "kind": kind}
        })
    }

    /// One observation per subject and coordinate shape, in the producer's external tagging: the
    /// producer test suite's every-subject fixture wrapped in observations.
    fn producer_bundle() -> Value {
        let latency = |p99: u64| json!({"Latency": {"p99_nanos": p99, "samples_nanos": [p99]}});
        json!([
            observation(
                json!({"ProtocolLayer": "wire"}),
                "ProtocolOverhead",
                latency(123_456)
            ),
            observation(
                json!({"ScalingPoint": {"configured_concurrency": 4, "offered_concurrency": 8}}),
                "ReadExecutorScaling",
                json!({"Throughput": {"items_completed": 500, "elapsed_nanos": 1_000_000_000_u64, "unit": "queries"}}),
            ),
            observation(
                json!("HardFloorWitness"),
                "Hf1IndexedPointLookup",
                latency(900_000)
            ),
            observation(
                json!("HardFloorWitness"),
                "Hf2OneHopExpansion",
                latency(1_800_000)
            ),
            observation(
                json!("HardFloorWitness"),
                "Hf3BatchedIngestThroughput",
                json!({"Throughput": {"items_completed": 60_000, "elapsed_nanos": 1_000_000_000_u64, "unit": "edges"}}),
            ),
            observation(
                json!("HardFloorWitness"),
                "Hf4ImmediateCommitLatency",
                latency(4_500_000)
            ),
            observation(
                json!("HardFloorWitness"),
                "Hf5EngineRssCeiling",
                json!({"Memory": {"engine_owned_rss_bytes": 200_000_000_u64, "configured_ceiling_bytes": 256_000_000_u64}}),
            ),
            observation(
                json!("HardFloorWitness"),
                "Hf6LargerThanCache",
                json!({"LargerThanCache": {
                    "dataset_bytes": 2_000_000_000_u64,
                    "configured_cache_bytes": 256_000_000_u64,
                    "expected_checksum": 0xDEAD_BEEF_u64,
                    "observed_checksum": 0xDEAD_BEEF_u64,
                    "termination": "Completed",
                    "peak_memory_bytes": 300_000_000_u64
                }}),
            ),
        ])
    }

    fn decode(value: &Value) -> Result<Vec<Observation>, serde_json::Error> {
        decode_bundle(&value.to_string())
    }

    #[test]
    fn decode_bundle_reads_the_producer_shaped_bundle() {
        let bundle = decode(&producer_bundle()).expect("the producer-shaped bundle decodes");
        assert_eq!(bundle.len(), 8);
        assert!(bundle.iter().all(|o| o.metadata == expected_metadata()));
        assert!(bundle.iter().all(|o| o.evidence.schema_version == 1));
        assert_eq!(
            bundle[0].coordinate,
            ObservationCoordinate::ProtocolLayer("wire".to_owned())
        );
        assert_eq!(
            bundle[1].coordinate,
            ObservationCoordinate::ScalingPoint {
                configured_concurrency: 4,
                offered_concurrency: 8,
            }
        );
        let subjects = bundle
            .iter()
            .map(|o| o.evidence.subject)
            .collect::<Vec<_>>();
        assert_eq!(
            subjects,
            [
                EvidenceSubject::ProtocolOverhead,
                EvidenceSubject::ReadExecutorScaling,
                EvidenceSubject::Hf1IndexedPointLookup,
                EvidenceSubject::Hf2OneHopExpansion,
                EvidenceSubject::Hf3BatchedIngestThroughput,
                EvidenceSubject::Hf4ImmediateCommitLatency,
                EvidenceSubject::Hf5EngineRssCeiling,
                EvidenceSubject::Hf6LargerThanCache,
            ]
        );
        assert_eq!(
            bundle[2].evidence.kind,
            EvidenceKind::Latency(LatencyEvidence {
                p99_nanos: 900_000,
                samples_nanos: vec![900_000],
            })
        );
        assert_eq!(
            bundle[4].evidence.kind,
            EvidenceKind::Throughput(ThroughputEvidence {
                items_completed: 60_000,
                elapsed_nanos: 1_000_000_000,
                unit: "edges".to_owned(),
            })
        );
        assert_eq!(
            bundle[6].evidence.kind,
            EvidenceKind::Memory(MemoryEvidence {
                engine_owned_rss_bytes: 200_000_000,
                configured_ceiling_bytes: 256_000_000,
            })
        );
        assert_eq!(
            bundle[7].evidence.kind,
            EvidenceKind::LargerThanCache(LargerThanCacheEvidence {
                dataset_bytes: 2_000_000_000,
                configured_cache_bytes: 256_000_000,
                expected_checksum: 0xDEAD_BEEF,
                observed_checksum: 0xDEAD_BEEF,
                termination: WorkloadTermination::Completed,
                peak_memory_bytes: 300_000_000,
            })
        );
        assert_eq!(decode(&json!([])).expect("an empty array decodes"), []);
        for termination in ["TimedOut", "Panicked"] {
            let mut bundle = producer_bundle();
            bundle[7]["evidence"]["kind"]["LargerThanCache"]["termination"] = json!(termination);
            assert!(decode(&bundle).is_ok(), "{termination} decodes");
        }
    }

    /// Every struct-shaped level rejects an undeclared key, including an embedded threshold.
    #[test]
    fn decode_bundle_rejects_an_unknown_field_at_every_level() {
        let planted: [(&str, Plant); 9] = [
            ("observation", |b| b[0]["extra"] = json!(1)),
            ("metadata", |b| b[0]["metadata"]["extra"] = json!(1)),
            ("record", |b| b[0]["evidence"]["threshold_nanos"] = json!(1)),
            ("latency", |b| {
                b[2]["evidence"]["kind"]["Latency"]["threshold_nanos"] = json!(1_000_000)
            }),
            ("throughput", |b| {
                b[4]["evidence"]["kind"]["Throughput"]["extra"] = json!(1)
            }),
            ("memory", |b| {
                b[6]["evidence"]["kind"]["Memory"]["extra"] = json!(1)
            }),
            ("larger than cache", |b| {
                b[7]["evidence"]["kind"]["LargerThanCache"]["extra"] = json!(1)
            }),
            ("scaling point", |b| {
                b[1]["coordinate"]["ScalingPoint"]["extra"] = json!(1)
            }),
            ("metadata threshold", |b| {
                b[0]["metadata"]["threshold_nanos"] = json!(1)
            }),
        ];
        for (level, plant) in planted {
            let mut bundle = producer_bundle();
            plant(&mut bundle);
            let error = decode(&bundle).expect_err(level).to_string();
            assert!(error.contains("unknown field"), "{level}: {error}");
        }
    }

    #[test]
    fn decode_bundle_rejects_a_negative_integer_a_wrong_variant_and_a_non_array() {
        let planted: [(&str, Plant); 7] = [
            ("negative seed", |b| b[0]["metadata"]["seed"] = json!(-1)),
            ("negative p99", |b| {
                b[2]["evidence"]["kind"]["Latency"]["p99_nanos"] = json!(-1)
            }),
            ("negative schema", |b| {
                b[0]["evidence"]["schema_version"] = json!(-1)
            }),
            ("unknown subject", |b| {
                b[0]["evidence"]["subject"] = json!("Hf7")
            }),
            ("unknown kind", |b| {
                b[0]["evidence"]["kind"] = json!({"Bandwidth": {"bytes": 1}})
            }),
            ("unknown coordinate", |b| {
                b[0]["coordinate"] = json!("Elsewhere")
            }),
            ("unknown termination", |b| {
                b[7]["evidence"]["kind"]["LargerThanCache"]["termination"] = json!("Aborted")
            }),
        ];
        for (case, plant) in planted {
            let mut bundle = producer_bundle();
            plant(&mut bundle);
            assert!(decode(&bundle).is_err(), "{case} must be rejected");
        }
        assert!(
            decode_bundle("{}").is_err(),
            "a bare object is not a bundle"
        );
        assert!(decode_bundle("not json").is_err());
    }

    /// Phase R Slice 8k: the reader accepts the governed legacy cache key for one release, and serde's
    /// shared field slot rejects both names together, equal or not, instead of preferring one.
    #[test]
    fn reproducibility_metadata_decodes_the_governed_legacy_cache_key_for_one_release() {
        let with_cache_keys = |entries: &[(&str, u64)]| {
            // Raw JSON text, so the cache keys reach the deserializer in exactly the order written;
            // a `Value` object would sort them.
            let mut value = metadata();
            let object = value.as_object_mut().expect("metadata is an object");
            object.remove("store_cache_bytes");
            let rest = value.to_string();
            let mut text = String::from("{");
            for (key, cache_bytes) in entries {
                text.push_str(&format!("{}:{cache_bytes},", json!(key)));
            }
            text.push_str(&rest[1..]);
            serde_json::from_str::<ReproducibilityMetadata>(&text)
        };
        let canonical = with_cache_keys(&[("store_cache_bytes", 1024)]).expect("canonical only");
        assert_eq!(canonical, expected_metadata());
        let legacy = with_cache_keys(&[(LEGACY_CACHE_KEY, 1024)]).expect("legacy only");
        assert_eq!(legacy, expected_metadata());
        for both in [
            [("store_cache_bytes", 1024), (LEGACY_CACHE_KEY, 1024)],
            [("store_cache_bytes", 1024), (LEGACY_CACHE_KEY, 2048)],
            [(LEGACY_CACHE_KEY, 2048), ("store_cache_bytes", 1024)],
        ] {
            let error = with_cache_keys(&both).expect_err("both keys").to_string();
            assert!(error.contains("duplicate field"), "{both:?}: {error}");
        }
        let error = with_cache_keys(&[]).expect_err("neither key").to_string();
        assert!(error.contains("missing field"), "{error}");
        let error = with_cache_keys(&[("store_cache_bytes", 1024), ("cache_mib", 1)])
            .expect_err("an unknown key")
            .to_string();
        assert!(error.contains("unknown field"), "{error}");

        // The legacy key decodes through the whole bundle too.
        let mut bundle = producer_bundle();
        let object = bundle[0]["metadata"]
            .as_object_mut()
            .expect("metadata is an object");
        object.remove("store_cache_bytes");
        object.insert(LEGACY_CACHE_KEY.to_owned(), json!(1024));
        let decoded = decode(&bundle).expect("a legacy-keyed bundle decodes");
        assert_eq!(decoded[0].metadata, expected_metadata());
    }

    /// Phase R Slice 8k: a sidecar carrying only the governed legacy cache key with a zero value
    /// decodes, and the witness-metadata stage then rejects it by the zero-capacity rule.
    #[test]
    fn a_legacy_only_zero_cache_size_decodes_and_then_fails_the_zero_capacity_rule() {
        use crate::perf_gate::args::HardFloor;
        use crate::perf_gate::witness_metadata::{check, MetadataError, MetadataRule};

        let mut bundle = producer_bundle();
        let object = bundle[2]["metadata"]
            .as_object_mut()
            .expect("metadata is an object");
        object.remove("store_cache_bytes");
        object.insert(LEGACY_CACHE_KEY.to_owned(), json!(0));
        let decoded = decode(&bundle).expect("the legacy key decodes");
        assert_eq!(decoded[2].metadata.store_cache_bytes, 0);
        assert_eq!(
            check(HardFloor::Hf1, &decoded[2].metadata),
            Err(MetadataError {
                floor: HardFloor::Hf1,
                rule: MetadataRule::ZeroCacheBytes,
            })
        );
    }
}
